package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	driver "github.com/go-sql-driver/mysql"
)

const (
	obTenantSQL   = "SELECT COUNT(*) FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE='USER' AND TENANT_ID=? AND COMPATIBILITY_MODE='MYSQL'"
	obIdentitySQL = "SELECT VERSION(),effective_tenant_id(),CURRENT_USER(),DATABASE(),CONNECTION_ID(),@@session.foreign_key_checks,@@SESSION.sql_mode"
	obLimitsSQL   = "SELECT @@time_zone,@@ob_query_timeout,@@ob_trx_timeout,@@ob_trx_idle_timeout,@@ob_trx_lock_timeout,@@autocommit"
	// Leave bare equality predicates available for pushdown, but require exact
	// bytes too. All locations must identify one non-null table, including
	// during a replacement. Never pre-filter by expected ID or limit rows.
	obTableIDSQL = "SELECT /*+ DYNAMIC_SAMPLING(0) */ IF(MIN(TABLE_ID)=MAX(TABLE_ID) AND COUNT(TABLE_ID)=COUNT(*),MIN(TABLE_ID),0) FROM oceanbase.DBA_OB_TABLE_LOCATIONS WHERE DATABASE_NAME=? AND TABLE_NAME=? AND BINARY DATABASE_NAME=BINARY ? AND BINARY TABLE_NAME=BINARY ? AND TABLE_TYPE='USER TABLE'"
	obStopSQL    = "SELECT COUNT(CASE WHEN ID=? OR (PROXY_SESSID=? AND PROXY_SESSID<>0) THEN 1 END),COUNT(CASE WHEN ID=CONNECTION_ID() THEN 1 END),MIN(CASE WHEN ID=CONNECTION_ID() THEN PROXY_SESSID END) FROM oceanbase.GV$OB_PROCESSLIST WHERE ID IN (?,CONNECTION_ID()) OR (PROXY_SESSID=? AND PROXY_SESSID<>0)"
)

var obRelease = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+-OceanBase(_CE)?-v4\.[23]\.[0-9]+(\.[0-9]+)?$`)

// Capture only the failed check and driver number. Never retain driver text.
type obIdentityFailure struct {
	binding string
	stage   string
	number  uint16
	cause   error
}

func (e *obIdentityFailure) Error() string { return e.cause.Error() }
func (e *obIdentityFailure) Unwrap() error { return e.cause }
func obIdentityError(ctx context.Context, stage string, err error) error {
	return obReadFailure(ctx, stage, ErrIdentity, err)
}

func obConnectionLost(err error) bool {
	return errors.Is(err, sqldriver.ErrBadConn) || errors.Is(err, driver.ErrInvalidConn) || errors.Is(err, driver.ErrPktSync) ||
		errors.Is(err, driver.ErrPktSyncMul) || errors.Is(err, driver.ErrMalformPkt) || errors.Is(err, driver.ErrBusyBuffer) ||
		errors.Is(err, sql.ErrConnDone) || errors.Is(err, sql.ErrTxDone) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func obReadFailure(ctx context.Context, stage string, kind, err error) error {
	e := &obIdentityFailure{stage: stage, cause: sessionError(ctx, kind)}
	// A driver can report a deadline or cancellation before ctx.Err()
	// changes. Keep only known sentinels, never the raw driver message.
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded, ErrRollback, ErrCommitUnknown} {
		if errors.Is(err, cause) && !errors.Is(e.cause, cause) {
			e.cause = errors.Join(e.cause, cause)
		}
	}
	if obConnectionLost(err) {
		e.cause = errors.Join(e.cause, sql.ErrConnDone)
	}
	var server *driver.MySQLError
	if errors.As(err, &server) {
		e.number = server.Number
	} else if err != nil && !errors.Is(e.cause, sql.ErrConnDone) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrRollback) && !errors.Is(err, ErrCommitUnknown) && !errors.Is(err, ErrIdentity) && !errors.Is(err, ErrStructure) && !errors.Is(err, ErrPlan) {
		// Unknown transport or driver errors can leave connection state ambiguous.
		e.cause = errors.Join(e.cause, sql.ErrConnDone)
	}
	return e
}

func obInspectSession(ctx context.Context, q mysqlQuery, t Target, worker string) (Session, error) {
	return obInspectSessionLimits(ctx, q, t, worker, nil, nil)
}

// GuardedTransactionLimit advertises the session ceiling supported by the
// pre-commit fence. Older adapters can continue using shorter limits.
func (OBEngine) GuardedTransactionLimit() time.Duration { return obGuardedTransactionLimit }

const obGuardedTransactionLimit = 8 * time.Second

func obInspectSessionLimits(ctx context.Context, q mysqlQuery, t Target, worker string, txLimit *time.Duration, run *obRun) (Session, error) {
	if strings.TrimSpace(t.Resource) == "" || !sessionIdentifier.MatchString(t.Schema) || !sessionIdentifier.MatchString(t.Table) {
		return Session{}, ErrIdentity
	}
	var variable, mode, version, account, schema, sqlMode, zone string
	var tenant, query, trx, idle, lock int64
	var id uint64
	var fk, autocommit int
	if err := q.QueryRowContext(ctx, "SHOW VARIABLES LIKE 'ob_compatibility_mode'").Scan(&variable, &mode); err != nil {
		return Session{}, obIdentityError(ctx, "ob_mode_read", err)
	}
	if variable != "ob_compatibility_mode" || mode != "MYSQL" {
		return Session{}, obIdentityError(ctx, "ob_mode_mismatch", nil)
	}
	if err := q.QueryRowContext(ctx, obIdentitySQL).Scan(&version, &tenant, &account, &schema, &id, &fk, &sqlMode); err != nil {
		return Session{}, obIdentityError(ctx, "ob_session_read", err)
	}
	if !obRelease.MatchString(version) || tenant <= 1000 || tenant%2 != 0 || t.ServerUUID != "ob-tenant:bound-target:"+strconv.FormatInt(tenant, 10) || schema != t.Schema || id == 0 || fk != 1 || strings.Contains(strings.ToUpper(sqlMode), "ANSI_QUOTES") {
		return Session{}, obIdentityError(ctx, "ob_session_mismatch", nil)
	}
	if err := q.QueryRowContext(ctx, obLimitsSQL).Scan(&zone, &query, &trx, &idle, &lock, &autocommit); err != nil {
		return Session{}, obIdentityError(ctx, "ob_limits_read", err)
	}
	if autocommit != 1 {
		return Session{}, obIdentityError(ctx, "ob_autocommit_mismatch", nil)
	}
	if !(t.acceptsZone(zone) || t.unixClock() && zone == "+08:00") || query < 1 || query > 3000000 || trx < 1 || trx > obGuardedTransactionLimit.Microseconds() || idle < 1 || idle > obGuardedTransactionLimit.Microseconds() || lock < 1 || lock > 1000000 {
		return Session{}, obIdentityError(ctx, "ob_limits_mismatch", nil)
	}
	user, host, ok := strings.Cut(account, "@")
	if !ok || user == "" || host == "" || strings.ContainsAny(user+host, "'\x60\\\x00\r\n@") {
		return Session{}, obIdentityError(ctx, "ob_account_mismatch", nil)
	}
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(account)))
	if t.AccountDigest != "" && hash != t.AccountDigest {
		return Session{}, obIdentityError(ctx, "ob_account_mismatch", nil)
	}
	t.AccountDigest = hash
	if run != nil && run.deleteBudget {
		run.rememberQueryLimit(time.Duration(query) * time.Microsecond)
	}
	if txLimit != nil {
		*txLimit = time.Duration(min(trx, idle)) * time.Microsecond
	}
	return Session{Target: t, ConnectionID: id, Worker: worker}, nil
}

func obInspect(ctx context.Context, q mysqlQuery, t Target, worker string) (Session, error) {
	session, err := obInspectSession(ctx, q, t, worker)
	if err != nil {
		return Session{}, err
	}
	tenantRaw := strings.TrimPrefix(t.ServerUUID, "ob-tenant:bound-target:")
	tenant, err := strconv.ParseInt(tenantRaw, 10, 64)
	if err != nil || tenant <= 1000 {
		return Session{}, obIdentityError(ctx, "ob_session_mismatch", nil)
	}
	var tenants int
	if err := q.QueryRowContext(ctx, obTenantSQL, tenant).Scan(&tenants); err != nil {
		return Session{}, obIdentityError(ctx, "ob_tenant_read", err)
	}
	if tenants != 1 {
		return Session{}, obIdentityError(ctx, "ob_tenant_mismatch", nil)
	}
	key, err := obCheckTableID(ctx, q, session.Target)
	if err != nil {
		return Session{}, err
	}
	session.Target.TableID = key
	return session, nil
}

// The location view can require a new plan inside a pinned transaction.
// Keep sampling disabled on this lookup, just as on obPlanSafetyQuery.
func obCheckTableID(ctx context.Context, q mysqlQuery, t Target) (string, error) {
	var table int64
	if err := q.QueryRowContext(ctx, obTableIDSQL, t.Schema, t.Table, t.Schema, t.Table).Scan(&table); err != nil {
		return "", obIdentityError(ctx, "ob_table_read", err)
	}
	if table <= 0 {
		return "", obIdentityError(ctx, "ob_table_missing", nil)
	}
	key := strconv.FormatInt(table, 10)
	if t.TableID != "" && key != t.TableID {
		return "", obIdentityError(ctx, "ob_table_mismatch", nil)
	}
	return key, nil
}

// Acquire verifies a pinned session without changing settings or taking an
// advisory lock. Tenant numbers are cluster-local: Resource is a trusted
// controller pin; it must never come from an unverified target endpoint.
func (OBEngine) Acquire(ctx context.Context, c *sql.Conn, t Target, worker string) (Session, error) {
	if ctx == nil || c == nil || strings.TrimSpace(worker) == "" {
		return Session{}, ErrIdentity
	}
	op, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	w, err := obInspect(op, c, t, worker)
	if err != nil {
		return Session{}, err
	}
	route, err := ReadOBRoute(op, c)
	if err != nil {
		return Session{}, err
	}
	if route.Backend != w.ConnectionID {
		return Session{}, obIdentityError(op, "ob_backend_mismatch", nil)
	}
	w.OBRoute, w.obConn = route, c
	return w, nil
}

// VerifyStopped checks all prior writer sessions against the tenant-wide view
// using an independent observer. Absence never resolves a commit ambiguity.
func (OBEngine) VerifyStopped(ctx context.Context, c *sql.Conn, prior Prior) (Proof, error) {
	prior.Writers = slices.Clone(prior.Writers)
	proof := Proof{Prior: prior, State: "inconclusive"}
	b := prior.Binding
	if ctx == nil || c == nil || len(prior.Writers) == 0 || len(prior.Writers) > 8 || b.TaskID == "" || b.RunID == "" || b.UnitID == "" || b.Epoch == 0 || b.ApprovedDigest == "" {
		return proof, ErrStopProof
	}
	op, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ids := map[uint64]bool{}
	proxies := map[uint64]bool{}
	workers := map[string]bool{}
	t := prior.Writers[0].Target
	for _, w := range prior.Writers {
		if workers[w.Worker] || w.obConn == c || w.OBRoute.Proxy != 0 && proxies[w.OBRoute.Proxy] || w.OBRoute.Backend != w.ConnectionID || w.Target != t || t.TableID == "" || t.AccountDigest == "" || w.LockName != "" || w.Worker == "" || w.ConnectionID == 0 || ids[w.ConnectionID] {
			return proof, ErrStopProof
		}
		ids[w.ConnectionID] = true
		proxies[w.OBRoute.Proxy] = true
		workers[w.Worker] = true
	}
	before, err := obInspect(op, c, t, "observer")
	if err != nil || ids[before.ConnectionID] {
		return proof, sessionError(op, ErrStopProof)
	}
	state := "stopped"
	for _, w := range prior.Writers {
		var observerProxy obNullUint64
		var seen, self, warnings int
		e := Evidence{Session: w, State: "inconclusive", Basis: "visibility"}
		if c.QueryRowContext(op, obStopSQL, w.ConnectionID, w.OBRoute.Proxy, w.ConnectionID, w.OBRoute.Proxy).Scan(&seen, &self, &observerProxy) == nil && observerProxy == 0 && self == 1 && seen >= 0 && c.QueryRowContext(op, "SHOW COUNT(*) WARNINGS").Scan(&warnings) == nil && warnings == 0 {
			// A disconnected proxy may reconnect or retain unobservable backends.
			// Without an external client fence, absence alone is insufficient.
			if seen == 0 && w.OBRoute.Proxy == 0 {
				e.State, e.Basis = "stopped", "tenant_session_absent"
			} else if seen > 0 {
				e.State, e.Basis = "active", "tenant_session_present"
			}
		}
		e.ObservedAt = time.Now().UTC()
		proof.Evidence = append(proof.Evidence, e)
		if state == "stopped" || e.State == "active" {
			state = e.State
		}
	}
	after, err := obInspect(op, c, t, "observer")
	if err != nil || after != before || op.Err() != nil || state == "inconclusive" {
		return proof, sessionError(op, ErrStopProof)
	}
	proof.State = state
	return proof, nil
}

// InitializationIdentityFailure reports sanitized diagnostics for Acquire or NewRun.
// confirmed refers only to the identity rejection and route probe rollback.
// The caller must independently establish a fresh run, no Run call and closure.
func (OBEngine) InitializationIdentityFailure(err error) (stage string, number uint16, confirmed bool) {
	var detail *obIdentityFailure
	if !errors.As(err, &detail) {
		return "", 0, false
	}
	return detail.stage, detail.number, errors.Is(err, ErrIdentity) && !errors.Is(err, sql.ErrConnDone) && !errors.Is(err, ErrRollback) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrCommitUnknown)
}
