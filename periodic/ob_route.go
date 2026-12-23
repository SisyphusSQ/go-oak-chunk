package periodic

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
)

// OBRoute is a correlation key, never a client incarnation. A zero proxy
// requires an explicitly observed zero or SQL NULL from a single matching
// GV$OB_PROCESSLIST row (direct OBServer session on OB 4.x), not a missing
// column or legacy JSON record.
type OBRoute struct {
	Backend uint64 `json:"backend"`
	Proxy   uint64 `json:"proxy"`
}

// obNullUint64 decodes GV$OB_PROCESSLIST.PROXY_SESSID, which is bigint(20)
// unsigned NULL: direct OBServer sessions on OB 4.x return SQL NULL, while
// OBProxy sessions can exceed math.MaxInt64.
type obNullUint64 uint64

func (n *obNullUint64) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		*n = 0
		return nil
	case uint64:
		*n = obNullUint64(v)
		return nil
	case int64:
		if v < 0 {
			return errors.New("negative proxy session id")
		}
		*n = obNullUint64(v)
		return nil
	case []byte:
		u, err := strconv.ParseUint(string(v), 10, 64)
		if err != nil {
			return err
		}
		*n = obNullUint64(u)
		return nil
	case string:
		u, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return err
		}
		*n = obNullUint64(u)
		return nil
	default:
		return errors.New("unsupported proxy session id type")
	}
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
		if err := ctx.Err(); err != nil {
			return OBRoute{}, obIdentityError(ctx, "ob_route_read", err)
		}
		// Cancel instead of waiting for a lock stranded by a driver panic.
		txCtx, txCancel := transactionContext(ctx, sessionTimeout)
		defer txCancel()
		defer func() {
			if recover() != nil {
				route, err = OBRoute{}, errors.Join(ErrRollback, ErrIdentity)
			}
		}()
		tx, beginErr := v.BeginTx(txCtx, nil)
		if beginErr != nil {
			return OBRoute{}, obIdentityError(ctx, "ob_route_read", beginErr)
		}
		defer func() {
			if recover() != nil {
				route, err = OBRoute{}, errors.Join(ErrRollback, ErrIdentity)
				return
			}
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

// A deadline can pass before the timer publishes cancellation. Check the
// absolute deadline between proof queries as well as at acceptance.
func obProofContextErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if end, ok := ctx.Deadline(); ok && !time.Now().Before(end) {
		return context.DeadlineExceeded
	}
	return nil
}

func obProofWarnings(ctx context.Context, q mysqlQuery, warnings *int) error {
	if err := obProofContextErr(ctx); err != nil {
		return err
	}
	return q.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(warnings)
}

func readOBTxRoute(ctx context.Context, q *sql.Tx, stage string) (OBRoute, error) {
	return observeOBTxRoute(ctx, q, stage, &obWriteTrace{})
}

func observeOBTxRoute(ctx context.Context, q *sql.Tx, stage string, s *obWriteTrace) (OBRoute, error) {
	var route OBRoute
	var proxy obNullUint64
	var count, warnings int
	s.point = "route_read"
	if err := obProofContextErr(ctx); err != nil {
		return OBRoute{}, obIdentityError(ctx, stage, err)
	}
	start := time.Now()
	err := q.QueryRowContext(ctx, obRouteSQL).Scan(&route.Backend, &count, &proxy)
	s.routeRead = time.Since(start)
	if err != nil || count != 1 || route.Backend == 0 {
		if err == nil {
			s.reason = "row_count"
			if route.Backend == 0 && count == 1 {
				s.reason = "backend_missing"
			}
		}
		return OBRoute{}, obIdentityError(ctx, stage, err)
	}
	// A late reply belongs to the read, even when the warnings
	// probe would also refuse to run on this expired context.
	if err := obProofContextErr(ctx); err != nil {
		return OBRoute{}, obIdentityError(ctx, stage, err)
	}
	s.point = "route_warnings"
	start = time.Now()
	err = obProofWarnings(ctx, q, &warnings)
	s.warnings = time.Since(start)
	if err != nil || warnings != 0 {
		if err == nil {
			s.reason = "warnings"
		}
		return OBRoute{}, obIdentityError(ctx, stage, err)
	}
	route.Proxy = uint64(proxy)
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
//
// OB 4.3.5 can return 4016 when evaluating the hidden @@SESSION marker
// after SET TRANSACTION (including after rollback). Read the same flag from
// the current ODP client session, without an explicit session ID. Independently
// require the server's live transaction to stay pinned across all probes.
const (
	obTxStateSQL  = "SELECT @@SESSION.tx_isolation,CONNECTION_ID(),TRANS_ID,TRANS_STATE FROM oceanbase.GV$OB_PROCESSLIST WHERE ID=CONNECTION_ID()"
	obTxMarkerSQL = "SHOW PROXYSESSION VARIABLES ALL LIKE 'ob_proxy_set_trx_executed'"
)

type obTxBinding struct {
	observed, expectedState bool
	marker                  obMarkerProof
	reason                  string
	isolation               sql.IsolationLevel
	backend                 uint64
	txID                    uint64
}

// QueryRow would silently accept a second match (including a user variable
// or a LIKE wildcard match). Require exactly one row and one result set.
func obBindingRow(ctx context.Context, q mysqlQuery, query string, dest ...any) error {
	if err := obProofContextErr(ctx); err != nil {
		return err
	}
	rows, err := q.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	if !rows.Next() {
		if rows.Err() == nil {
			return errOBBindingRows
		}
		return errors.Join(ErrIdentity, rows.Err())
	}
	if err = rows.Scan(dest...); err != nil {
		return err
	}
	if rows.Next() || rows.NextResultSet() {
		return errOBBindingRows
	}
	return rows.Err()
}

func readOBBinding(ctx context.Context, q mysqlQuery, active bool) (obTxBinding, error) {
	var b obTxBinding
	var name, state string
	if err := obBindingRow(ctx, q, obTxStateSQL, &name, &b.backend, &b.txID, &state); err != nil {
		return b, err
	}
	var warnings int
	if err := obProofWarnings(ctx, q, &warnings); err != nil {
		return b, err
	}
	if warnings != 0 {
		b.reason = "warnings"
		return b, ErrIdentity
	}
	if b.backend == 0 {
		b.reason = "backend_missing"
		return b, ErrIdentity
	}
	b.observed = obProofContextErr(ctx) == nil
	b.expectedState = (active && state == "ACTIVE") || (!active && state == "")
	switch strings.ToUpper(name) {
	case "READ-COMMITTED":
		b.isolation = sql.LevelReadCommitted
	case "REPEATABLE-READ":
		b.isolation = sql.LevelRepeatableRead
	case "SERIALIZABLE":
		b.isolation = sql.LevelSerializable
	default:
		b.reason = "isolation_unsupported"
		return b, ErrIdentity
	}
	want := "0"
	if active {
		if b.txID == 0 {
			b.reason = "tx_missing"
			return b, ErrIdentity
		}
		if state != "ACTIVE" {
			b.reason = "inactive"
			return b, ErrIdentity
		}
		want = "1"
	} else if b.txID != 0 || state != "" {
		b.reason = "not_idle"
		return b, ErrIdentity
	}

	// ODP also lists user variables. Only the read-only session system variable is evidence.
	var variable, source, modified, flags string
	var value sql.NullString
	if err := obBindingRow(ctx, q, obTxMarkerSQL, &variable, &value, &source, &modified, &flags); err != nil {
		return b, err
	}
	flags = strings.Join(strings.Fields(flags), " ")
	if b.observed && obProofContextErr(ctx) == nil {
		b.marker = classifyOBMarker(variable, value, source, modified, flags)
	}
	if !value.Valid || value.String != want {
		b.reason = "marker_value"
		return b, ErrIdentity
	}
	if variable != "ob_proxy_set_trx_executed" || source != "sys var" ||
		flags != "&& invisible && session_scope && readonly" {
		b.reason = "marker_metadata"
		return b, ErrIdentity
	}
	return b, nil
}

func obIdleIsolation(ctx context.Context, c *sql.Conn) (sql.IsolationLevel, error) {
	return (&obJob{conn: c}).idleIsolation(ctx)
}

func (j *obJob) idleIsolation(ctx context.Context) (sql.IsolationLevel, error) {
	b, err := readOBBinding(ctx, j.conn, false)
	if err != nil {
		j.proof.observe(b, 0, 0, sql.LevelDefault)
		return 0, b.failure(ctx, "ob_tx_binding", err)
	}
	return b.isolation, nil
}

func (j *obJob) checkTxBinding(ctx context.Context, backend uint64, stage string) (uint64, error) {
	b, err := readOBBinding(ctx, j.tx, true)
	switch {
	case err != nil:
	case b.isolation != j.isolation:
		b.reason = "isolation_changed"
	case backend != 0 && b.backend != backend:
		b.reason = "backend_changed"
	case j.txID != 0 && b.txID != j.txID:
		b.reason = "tx_changed"
	}
	if err != nil || b.reason != "" {
		j.proof.observe(b, backend, j.txID, j.isolation)
		switch {
		case stage == "ob_tx_commit_route":
			j.bindingPoint = "after_delete"
		case j.guardEntered:
			j.bindingPoint = "after_permit"
		case backend == 0:
			j.bindingPoint = "after_pin"
		default:
			j.bindingPoint = "after_safety"
		}
		return 0, b.failure(ctx, stage, err)
	}
	j.txID = b.txID
	return b.backend, nil
}
