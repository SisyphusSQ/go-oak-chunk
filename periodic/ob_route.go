package periodic

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
)

// OBRoute is a correlation key, never a client incarnation. A zero proxy
// requires an explicitly observed zero, not a missing column or legacy record.
type OBRoute struct {
	Backend uint64 `json:"backend"`
	Proxy   uint64 `json:"proxy"`
}

func (r *OBRoute) UnmarshalJSON(data []byte) error {
	// A last-wins decoder could silently turn a proxy into a direct writer.
	dec := json.NewDecoder(bytes.NewReader(data))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return ErrIdentity
	}
	var backend, proxy *uint64
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return ErrIdentity
		}
		switch key {
		case "backend":
			if backend != nil || dec.Decode(&backend) != nil || backend == nil {
				return ErrIdentity
			}
		case "proxy":
			if proxy != nil || dec.Decode(&proxy) != nil || proxy == nil {
				return ErrIdentity
			}
		default:
			return ErrIdentity
		}
	}
	if token, err := dec.Token(); err != nil || token != json.Delim('}') || backend == nil || proxy == nil {
		return ErrIdentity
	}
	*r = OBRoute{Backend: *backend, Proxy: *proxy}
	return nil
}

const obRouteSQL = "SELECT CONNECTION_ID(),COUNT(*),MIN(PROXY_SESSID) FROM oceanbase.GV$OB_PROCESSLIST WHERE ID=CONNECTION_ID()"

// ReadOBRoute keeps the process-list read and its diagnostics on one
// transaction. Never read warning state from an independently routed query.
func ReadOBRoute(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) (route OBRoute, err error) {
	switch v := q.(type) {
	case *sql.Conn:
		if v == nil {
			return OBRoute{}, ErrIdentity
		}
		// Keep the named err visible to the rollback defer in this case.
		tx, beginErr := v.BeginTx(ctx, nil)
		if beginErr != nil {
			return OBRoute{}, obIdentityError(ctx, "ob_route_read", beginErr)
		}
		defer func() {
			if rb := tx.Rollback(); rb != nil {
				route, err = OBRoute{}, errors.Join(ErrRollback, ErrIdentity, err)
			}
		}()
		return readOBTxRoute(ctx, tx, "ob_route_read")
	case *sql.Tx:
		if v != nil {
			return readOBTxRoute(ctx, v, "ob_route_read")
		}
	}
	return OBRoute{}, ErrIdentity
}

func readOBTxRoute(ctx context.Context, q *sql.Tx, stage string) (OBRoute, error) {
	var route OBRoute
	var count, warnings int
	if err := q.QueryRowContext(ctx, obRouteSQL).Scan(&route.Backend, &count, &route.Proxy); err != nil || count != 1 || route.Backend == 0 {
		return OBRoute{}, obIdentityError(ctx, stage, err)
	}
	if err := q.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&warnings); err != nil || warnings != 0 {
		return OBRoute{}, obIdentityError(ctx, stage, err)
	}
	return route, nil
}

// Allows rotation only within a live, exclusively borrowed sql.Conn. Callers
// must independently enforce that capability and the full target binding.
func (r OBRoute) Matches(next OBRoute) bool {
	return r.Backend != 0 && next.Backend != 0 && r.Proxy == next.Proxy && (r.Proxy != 0 || r.Backend == next.Backend)
}

// With ODP internal routing a table lookup may move to a participant,
// while CONNECTION_ID() follows the last server session. For a proxy writer
// make the existing isolation explicit for just the next transaction. The
// MySQL driver sends SET TRANSACTION ISOLATION LEVEL before START TRANSACTION.
// ODP routes a transaction with explicitly specified characteristics to
// its coordinator. This is a routing request, never evidence of identity.
const obTxStateSQL = "SELECT @@SESSION.tx_isolation,@@SESSION.ob_proxy_set_trx_executed,CONNECTION_ID()"

func obTxState(ctx context.Context, q mysqlQuery, specified int, stage string) (sql.IsolationLevel, uint64, error) {
	var name string
	var flag int
	var backend uint64
	if err := q.QueryRowContext(ctx, obTxStateSQL).Scan(&name, &flag, &backend); err != nil || flag != specified || backend == 0 {
		return 0, 0, obIdentityError(ctx, stage, err)
	}
	switch strings.ToUpper(name) {
	case "READ-COMMITTED":
		return sql.LevelReadCommitted, backend, nil
	case "REPEATABLE-READ":
		return sql.LevelRepeatableRead, backend, nil
	case "SERIALIZABLE":
		return sql.LevelSerializable, backend, nil
	}
	return 0, 0, obIdentityError(ctx, stage, nil)
}

// A successful BeginTx alone does not establish that the proxy honored
// the request. Check the server marker and the isolation on the live tx.
func (j *obJob) checkTxBinding(ctx context.Context, backend uint64, stage string) (uint64, error) {
	level, id, err := obTxState(ctx, j.tx, 1, stage)
	if err != nil {
		return 0, err
	}
	if level != j.isolation || backend != 0 && id != backend {
		return 0, obIdentityError(ctx, stage, nil)
	}
	return id, nil
}
