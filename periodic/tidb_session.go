package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	driver "github.com/go-sql-driver/mysql"
)

const tidbOOMConfig = `JSON_UNQUOTE(JSON_EXTRACT(@@tidb_config,'$."oom-action"'))`
const tidbIdentitySQL = "SELECT IF(TIDB_VERSION() IS NOT NULL,'tidb-cluster',NULL),CURRENT_USER(),DATABASE(),CONNECTION_ID(),@@session.time_zone,VERSION(),@@autocommit,@@tidb_mem_quota_query"
const tidbTableFrom = " FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'"
const tidbTableFields = "SELECT ENGINE,TIDB_PK_TYPE,TIDB_TABLE_ID"
const tidbPhysicalSQL = tidbTableFields + tidbTableFrom
const tidbDateCatalogSQL = tidbTableFields + "," + tidbSafetyExpressions + "," + tidbDateOrdering + tidbTableFrom

// Created and consumed inside one guard on the same connection. The
// physical table, safety predicates and ordering all have to pass.
type tidbDateCatalog struct {
	grantee string
	order   sql.NullInt64
}

var tidbRelease = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+-TiDB-v([4-9]|[1-9][0-9]+)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?(\+[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$`)

func tidbServerError(err error, code uint16) bool {
	var server *driver.MySQLError
	return errors.As(err, &server) && server.Number == code
}

func tidbParsePKKind(raw string, legacy bool) (string, bool) {
	if !legacy {
		if raw == "CLUSTERED" || raw == "NONCLUSTERED" {
			return raw, true
		}
		return "", false
	}
	switch {
	case raw == "NOT_SHARDED(PK_IS_HANDLE)", strings.HasPrefix(raw, "PK_AUTO_RANDOM_BITS="):
		return "CLUSTERED", true
	case raw == "NOT_SHARDED", strings.HasPrefix(raw, "SHARD_BITS="):
		return "NONCLUSTERED", true
	default:
		return "", false
	}
}

func tidbPhysical(ctx context.Context, q mysqlQuery, t Target, date *tidbDateCatalog) (id, kind string, err error) {
	id, kind, _, err = tidbPhysicalWithMode(ctx, q, t, date)
	return id, kind, err
}

func tidbPhysicalWithMode(ctx context.Context, q mysqlQuery, t Target, date *tidbDateCatalog) (id, kind string, legacyPK bool, err error) {
	var engine string
	var n int64
	read := func(legacy bool, pk *string) error {
		stmt := tidbPhysicalSQL
		args := []any{t.Schema, t.Table}
		fields := []any{&engine, pk, &n}
		var visible, fk, trigger int
		if date != nil {
			stmt = tidbDateCatalogSQL
			args = []any{date.grantee, t.Table, t.Schema, t.Schema, t.Table, t.Schema, t.Table}
			fields = append(fields, &visible, &fk, &trigger, &date.order)
		}
		if legacy {
			stmt = strings.Replace(stmt, "TIDB_PK_TYPE", "TIDB_ROW_ID_SHARDING_INFO", 1)
		}
		if err := q.QueryRowContext(ctx, stmt, args...).Scan(fields...); err != nil {
			return err
		}
		if date != nil && (visible != 1 || fk != 0 || trigger != 0 || !date.order.Valid || date.order.Int64 != 1 && date.order.Int64 != 2) {
			return ErrStructure
		}
		return nil
	}
	err = read(false, &kind)
	if tidbServerError(err, 1054) {
		legacyPK = true
		var sharding string
		err = read(true, &sharding)
		var ok bool
		kind, ok = tidbParsePKKind(sharding, true)
		if !ok {
			return "", "", true, ErrStructure
		}
	}
	if err != nil || n <= 0 || engine != "InnoDB" || (kind != "CLUSTERED" && kind != "NONCLUSTERED") {
		return "", "", legacyPK, sessionError(ctx, ErrStructure)
	}
	id = strconv.FormatInt(n, 10)
	if t.TableID != "" && t.TableID != id {
		return "", "", legacyPK, ErrIdentity
	}
	return id, kind, legacyPK, nil
}

// Private, short-lived evidence. Never put it on a plan or a checkpoint.
type tidbTableCheck struct {
	target        Target
	kind, grantee string
	account       string
	oomConfig     bool
	legacyPK      bool
	groupSet      bool
	date          *tidbDateCatalog
}

// The cluster route is bound by the controller; TiDB's MySQL protocol UUID
// is not a globally unique cluster identifier.
func (e TiDBEngine) identity(ctx context.Context, q mysqlQuery, t Target) (Session, tidbTableCheck, error) {
	return e.checkedIdentity(ctx, q, t, false)
}

func (e TiDBEngine) checkedIdentity(ctx context.Context, q mysqlQuery, t Target, combined bool) (Session, tidbTableCheck, error) {
	if strings.TrimSpace(t.Resource) == "" || t.ServerUUID != TiDBClusterIdentity || !sessionIdentifier.MatchString(t.Schema) || !sessionIdentifier.MatchString(t.Table) {
		return Session{}, tidbTableCheck{}, ErrIdentity
	}
	var cluster, account, schema, zone, version, oom string
	var connection uint64
	var auto, quota int
	fields := []any{&cluster, &account, &schema, &connection, &zone, &version, &auto, &quota}
	var oomConfig bool
	var err error
	if e.CompactChecks {
		fields = append(fields, &oom)
		err = q.QueryRowContext(ctx, tidbIdentitySQL+",@@global.tidb_mem_oom_action").Scan(fields...)
		if tidbServerError(err, 1193) {
			oomConfig = true
			err = q.QueryRowContext(ctx, tidbIdentitySQL+","+tidbOOMConfig).Scan(fields...)
		}
	} else {
		err = q.QueryRowContext(ctx, tidbIdentitySQL).Scan(fields...)
	}
	user, host, ok := strings.Cut(account, "@")
	if err != nil || !ok || user == "" || host == "" || strings.ContainsAny(account, "'\\") || strings.Contains(host, "@") || cluster != t.ServerUUID || schema != t.Schema || connection == 0 || !(t.acceptsZone(zone) || t.unixClock() && zone == "+08:00") || !tidbRelease.MatchString(version) || auto != 1 || quota != 100<<20 {
		return Session{}, tidbTableCheck{}, sessionError(ctx, ErrIdentity)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(account)))
	if t.AccountDigest != "" && t.AccountDigest != digest {
		return Session{}, tidbTableCheck{}, ErrIdentity
	}
	if !e.CompactChecks {
		err = q.QueryRowContext(ctx, "SELECT @@global.tidb_mem_oom_action").Scan(&oom)
		if tidbServerError(err, 1193) {
			oomConfig = true
			err = q.QueryRowContext(ctx, "SELECT "+tidbOOMConfig).Scan(&oom)
		}
	}
	if err != nil || !strings.EqualFold(oom, "cancel") {
		return Session{}, tidbTableCheck{}, sessionError(ctx, ErrIdentity)
	}
	grantee := "'" + user + "'@'" + host + "'"
	var date *tidbDateCatalog
	if combined && e.CompactChecks {
		date = &tidbDateCatalog{grantee: grantee}
	}
	id, kind, legacyPK, err := tidbPhysicalWithMode(ctx, q, t, date)
	if err != nil {
		return Session{}, tidbTableCheck{}, err
	}
	t.TableID, t.AccountDigest = id, digest
	return Session{Target: t, ConnectionID: connection}, tidbTableCheck{
		target:    t,
		kind:      kind,
		grantee:   grantee,
		account:   account,
		oomConfig: oomConfig,
		legacyPK:  legacyPK,
		date:      date,
		groupSet:  tidbGroupSetRelease(version),
	}, nil
}

// Acquire records a non-secret reference to an already-held platform lease.
// The caller owns this connection, session setup and actual lease lifecycle.
func (e TiDBEngine) Acquire(ctx context.Context, c *sql.Conn, t Target, leaseRef string) (Session, error) {
	if ctx == nil || c == nil || strings.TrimSpace(leaseRef) == "" {
		return Session{}, ErrIdentity
	}
	op, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	s, _, err := e.identity(op, c, t)
	if err != nil {
		return Session{}, err
	}
	s.Worker = leaseRef
	return s, nil
}
func (e TiDBEngine) writer(ctx context.Context, q mysqlQuery, s Session, combined bool) (tidbTableCheck, error) {
	if s.ConnectionID == 0 || s.LockName != "" || strings.TrimSpace(s.Worker) == "" {
		return tidbTableCheck{}, ErrIdentity
	}
	got, check, err := e.checkedIdentity(ctx, q, s.Target, combined)
	if err != nil {
		return tidbTableCheck{}, err
	}
	if got.ConnectionID != s.ConnectionID || got.Target != s.Target {
		return tidbTableCheck{}, ErrIdentity
	}
	return check, nil
}

// Release verifies the borrowed session only. It cannot release a platform
// lease or prove server-side stop after a transport error.
func (e TiDBEngine) Release(ctx context.Context, c *sql.Conn, s Session) error {
	if ctx == nil || c == nil {
		return ErrIdentity
	}
	op, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	_, err := e.writer(op, c, s, false)
	return err
}

// Use text protocol for the two distributed probes. Preparing a query with
// CONNECTION_ID() can itself generate a plan-cache warning on TiDB. Keep
// the live observer check in the same statement and reject every warning.
// Only the decimal encoding of a uint64 is inserted into these fixed queries.
func tidbProcesses(writer uint64) string {
	id := strconv.FormatUint(writer, 10)
	return "SELECT COUNT(CASE WHEN ID=" + id + " THEN 1 END),COUNT(CASE WHEN ID=CONNECTION_ID() THEN 1 END) FROM information_schema.CLUSTER_PROCESSLIST WHERE ID IN (" + id + ",CONNECTION_ID())"
}

func tidbTransactions(writer uint64) string {
	return "SELECT COUNT(*) FROM information_schema.CLUSTER_TIDB_TRX WHERE SESSION_ID=" + strconv.FormatUint(writer, 10)
}

// VerifyStopped is an independent observation, never commit evidence.
// Read warning_count immediately after each distributed query: missing nodes
// may otherwise look like a clean absence.
func (e TiDBEngine) VerifyStopped(ctx context.Context, c *sql.Conn, prior Prior) (Proof, error) {
	prior.Writers = slices.Clone(prior.Writers)
	p := Proof{Prior: prior, State: "inconclusive"}
	b := prior.Binding
	if ctx == nil || c == nil || len(prior.Writers) != 1 || strings.TrimSpace(b.RunID) == "" || strings.TrimSpace(b.TaskID) == "" || strings.TrimSpace(b.UnitID) == "" || strings.TrimSpace(b.ApprovedDigest) == "" || b.Epoch == 0 {
		return p, ErrStopProof
	}
	old := prior.Writers[0]
	if old.ConnectionID == 0 || old.LockName != "" || strings.TrimSpace(old.Worker) == "" || old.Target.AccountDigest == "" || old.Target.TableID == "" {
		return p, ErrStopProof
	}
	op, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	finish := func(state, basis string) (Proof, error) {
		p.State = state
		p.Evidence = []Evidence{{Session: old, State: state, Basis: basis, ObservedAt: time.Now().UTC()}}
		if state == "inconclusive" {
			return p, sessionError(op, ErrStopProof)
		}
		return p, nil
	}
	observer, check, err := e.identity(op, c, old.Target)
	if err != nil || observer.ConnectionID == old.ConnectionID || observer.Target != old.Target {
		return finish("inconclusive", "observer_identity")
	}
	var visible, present, self, trx, warnings int
	if c.QueryRowContext(op, "SELECT EXISTS(SELECT 1 FROM information_schema.USER_PRIVILEGES WHERE BINARY GRANTEE=BINARY ? AND PRIVILEGE_TYPE='PROCESS')", check.grantee).Scan(&visible) != nil || visible != 1 {
		return finish("inconclusive", "visibility")
	}
	clean := func() bool {
		return c.QueryRowContext(op, "SELECT @@warning_count").Scan(&warnings) == nil && warnings == 0
	}
	if c.QueryRowContext(op, tidbProcesses(old.ConnectionID)).Scan(&present, &self) != nil || !clean() || self != 1 || present < 0 || present > 1 {
		return finish("inconclusive", "process_list")
	}
	if present == 1 {
		return finish("active", "writer_present")
	}
	if c.QueryRowContext(op, tidbTransactions(old.ConnectionID)).Scan(&trx) != nil || !clean() || trx < 0 {
		return finish("inconclusive", "transactions")
	}
	if trx > 0 {
		return finish("active", "transaction_present")
	}
	after, _, err := e.identity(op, c, old.Target)
	if err != nil || after != observer || op.Err() != nil {
		return finish("inconclusive", "identity_changed")
	}
	return finish("stopped", "cluster_session_and_transaction_absent")
}
