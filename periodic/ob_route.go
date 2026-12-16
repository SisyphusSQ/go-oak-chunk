package periodic

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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
