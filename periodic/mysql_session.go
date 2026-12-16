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
)

const (
	sessionIdentitySQL = "SELECT @@server_uuid,CURRENT_USER(),DATABASE(),CONNECTION_ID(),@@session.time_zone,VERSION(),@@session.autocommit"
	sessionOwnerSQL    = "SELECT IS_USED_LOCK(?)"
	sessionTimeout     = 5 * time.Second
)

var sessionIdentifier = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_]{0,63}$")

// inspectIdentity pins both the authenticated principal (including its host)
// and the physical InnoDB table. A table rebuild invalidates the old proof.
func inspectIdentity(ctx context.Context, q mysqlQuery, target Target) (Session, error) {
	if ctx == nil || q == nil || strings.TrimSpace(target.Resource) == "" || strings.TrimSpace(target.ServerUUID) == "" || !sessionIdentifier.MatchString(target.Schema) || !sessionIdentifier.MatchString(target.Table) {
		return Session{}, ErrIdentity
	}
	var uuid, account, schema, zone, version string
	var id uint64
	var autocommit int
	if err := q.QueryRowContext(ctx, sessionIdentitySQL).Scan(&uuid, &account, &schema, &id, &zone, &version, &autocommit); err != nil {
		return Session{}, sessionError(ctx, ErrIdentity)
	}
	at := strings.LastIndexByte(account, '@')
	if uuid != target.ServerUUID || at <= 0 || at == len(account)-1 || schema != target.Schema || id == 0 || !(target.acceptsZone(zone) || target.unixClock() && zone == "+08:00") || autocommit != 1 {
		return Session{}, ErrIdentity
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(account)))
	if target.AccountDigest != "" && target.AccountDigest != digest {
		return Session{}, ErrIdentity
	}
	catalog := ""
	v := strings.ToLower(version)
	switch {
	case strings.Contains(v, "tidb"), strings.Contains(v, "oceanbase"), strings.Contains(v, "mariadb"):
		return Session{}, ErrIdentity
	case strings.HasPrefix(v, "5.7."):
		catalog = "INNODB_SYS_TABLES"
	case strings.HasPrefix(v, "8."):
		catalog = "INNODB_TABLES"
	default:
		return Session{}, ErrIdentity
	}
	// These ASCII identifiers require no InnoDB filename escaping. A missing
	// catalog row (including unsupported partition layouts) is not a proof.
	var physical uint64
	if err := q.QueryRowContext(ctx, "SELECT TABLE_ID FROM information_schema."+catalog+" WHERE NAME = BINARY ?", target.Schema+"/"+target.Table).Scan(&physical); err != nil {
		return Session{}, sessionError(ctx, ErrIdentity)
	}
	tableID := strconv.FormatUint(physical, 10)
	if physical == 0 || target.TableID != "" && target.TableID != tableID {
		return Session{}, ErrIdentity
	}
	target.AccountDigest, target.TableID = digest, tableID
	return Session{Target: target, ConnectionID: id}, nil
}

// Keep driver diagnostics private, but preserve cancellation for callers.
func sessionError(ctx context.Context, reason error) error {
	if err := ctx.Err(); err != nil {
		return errors.Join(reason, err)
	}
	return reason
}

func validSessionLock(name string) bool {
	return name != "" && len(name) <= 64 && strings.TrimSpace(name) == name && !strings.ContainsRune(name, 0)
}

func lockOwner(ctx context.Context, q mysqlQuery, name string) (int64, error) {
	var owner sql.NullInt64
	if err := q.QueryRowContext(ctx, sessionOwnerSQL, name).Scan(&owner); err != nil || owner.Valid && owner.Int64 <= 0 {
		return 0, sessionError(ctx, ErrLock)
	}
	// IS_USED_LOCK returns SQL NULL when the name has no owner.
	return owner.Int64, nil
}

func checkWriter(ctx context.Context, q mysqlQuery, writer Session) error {
	if !validSessionLock(writer.LockName) {
		return ErrLock
	}
	session, err := inspectIdentity(ctx, q, writer.Target)
	if err != nil {
		return err
	}
	if session.Target != writer.Target || session.ConnectionID != writer.ConnectionID {
		return ErrIdentity
	}
	owner, err := lockOwner(ctx, q, writer.LockName)
	if err != nil {
		return err
	}
	if uint64(owner) != writer.ConnectionID {
		return ErrLock
	}
	return nil
}

// Acquire borrows an exclusive, UTC-configured connection. The caller supplies
// its canonical target lock name. On ambiguous lock I/O the caller must discard
// the physical session, never return it to the pool or retry GET_LOCK in place.
func (MySQLEngine) Acquire(ctx context.Context, conn *sql.Conn, target Target, name string) (Session, error) {
	if ctx == nil || conn == nil {
		return Session{}, ErrIdentity
	}
	if !validSessionLock(name) {
		return Session{}, ErrLock
	}
	op, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	writer, err := inspectIdentity(op, conn, target)
	if err != nil {
		return Session{}, err
	}
	// MySQL allows recursive acquisition. Refuse even our own pre-existing lock.
	owner, err := lockOwner(op, conn, name)
	if err != nil {
		return Session{}, err
	}
	if owner != 0 {
		return Session{}, ErrLock
	}
	var locked int
	if err := conn.QueryRowContext(op, "SELECT GET_LOCK(?, 0)", name).Scan(&locked); err != nil || locked != 1 {
		return Session{}, sessionError(op, ErrLock)
	}
	writer.LockName = name
	if err := checkWriter(op, conn, writer); err != nil {
		return Session{}, errors.Join(ErrLock, err)
	}
	return writer, nil
}

// Release must run after the writer has finished on the same session. A failed
// release check requires quarantine by the connection owner.
func (MySQLEngine) Release(ctx context.Context, conn *sql.Conn, writer Session) error {
	if ctx == nil || conn == nil {
		return ErrIdentity
	}
	op, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	if err := checkWriter(op, conn, writer); err != nil {
		return err
	}
	var released int
	if err := conn.QueryRowContext(op, "SELECT RELEASE_LOCK(?)", writer.LockName).Scan(&released); err != nil || released != 1 {
		return sessionError(op, ErrLock)
	}
	owner, err := lockOwner(op, conn, writer.LockName)
	if err != nil {
		return err
	}
	if uint64(owner) == writer.ConnectionID {
		return ErrLock
	}
	return nil
}

const sessionStopSQL = "SELECT COUNT(CASE WHEN ID=? THEN 1 END),COUNT(CASE WHEN ID=CONNECTION_ID() THEN 1 END)," +
	"(SELECT COUNT(*) FROM information_schema.INNODB_TRX WHERE TRX_MYSQL_THREAD_ID=?),IS_USED_LOCK(?)," +
	"(SELECT COUNT(*) FROM information_schema.INNODB_TRX WHERE TRX_MYSQL_THREAD_ID=0) " +
	"FROM information_schema.PROCESSLIST WHERE ID IN (?,CONNECTION_ID())"

// VerifyStopped is read-only and independent of Runner. The caller must first
// fence the old epoch, protect the scope and supply the complete persisted list.
// A stopped proof is never evidence of commit or rollback.
func (MySQLEngine) VerifyStopped(ctx context.Context, observer *sql.Conn, prior Prior) (Proof, error) {
	prior.Writers = slices.Clone(prior.Writers)
	proof := Proof{Prior: prior, State: "inconclusive"}
	b := prior.Binding
	if ctx == nil || observer == nil || len(prior.Writers) == 0 || strings.TrimSpace(b.TaskID) == "" || strings.TrimSpace(b.RunID) == "" || strings.TrimSpace(b.UnitID) == "" || b.Epoch == 0 || strings.TrimSpace(b.ApprovedDigest) == "" {
		return proof, ErrStopProof
	}
	seen := make(map[uint64]bool)
	target := prior.Writers[0].Target
	for _, old := range prior.Writers {
		if old.Target != target || target.AccountDigest == "" || target.TableID == "" || !validSessionLock(old.LockName) || old.ConnectionID == 0 || seen[old.ConnectionID] {
			return proof, ErrStopProof
		}
		seen[old.ConnectionID] = true
	}
	op, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	state := "stopped"
	for _, old := range prior.Writers {
		e := observeSession(op, observer, old)
		proof.Evidence = append(proof.Evidence, e)
		if e.State == "active" || state == "stopped" {
			state = e.State
		}
	}
	proof.State = state
	if state == "inconclusive" {
		return proof, sessionError(op, ErrStopProof)
	}
	return proof, nil
}

func observeSession(ctx context.Context, observer *sql.Conn, old Session) Evidence {
	evidence := func(state, basis string) Evidence {
		return Evidence{Session: old, State: state, Basis: basis, ObservedAt: time.Now().UTC()}
	}
	current, err := inspectIdentity(ctx, observer, old.Target)
	if err != nil || current.ConnectionID == old.ConnectionID {
		return evidence("inconclusive", "observer_identity")
	}
	// INNODB_TRX requires PROCESS visibility. Also check the observer row;
	// a missing writer alone must never be interpreted as a stopped query.
	var present, self, transactions, detached int
	var owner sql.NullInt64
	if err := observer.QueryRowContext(ctx, sessionStopSQL, old.ConnectionID, old.ConnectionID, old.LockName, old.ConnectionID).Scan(&present, &self, &transactions, &owner, &detached); err != nil || self != 1 || present < 0 || present > 1 || transactions < 0 || owner.Valid && owner.Int64 <= 0 {
		return evidence("inconclusive", "visibility")
	}
	after, err := inspectIdentity(ctx, observer, old.Target)
	if err != nil || after != current || ctx.Err() != nil {
		return evidence("inconclusive", "identity_changed")
	}
	switch {
	case owner.Valid && uint64(owner.Int64) == old.ConnectionID:
		return evidence("active", "writer_lock")
	case transactions != 0:
		return evidence("active", "transaction")
	case detached != 0:
		// A detached rollback cannot be attributed to the old connection.
		return evidence("inconclusive", "unattributed_transaction")
	case present != 0:
		return evidence("inconclusive", "connection_id_present")
	default:
		return evidence("stopped", "session_transaction_lock_absent")
	}
}
