package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// MySQLPartitionEngine implements the single-writer serial per-partition MySQL
// cleanup path. Its zero value is ready.
type MySQLPartitionEngine struct{}

type MySQLPartitionPlan struct {
	Plan
	Partitions []string
	TableIDs   map[string]int64
}

type MySQLPartitionRequest struct {
	Lag        LagAdmission
	Binding    Binding
	Plan       MySQLPartitionPlan
	Writer     Session
	Window     Window
	Remaining  Limits
	Resume     map[string]Cursor
	NextNumber int
	Confirmed  int64
}

type MySQLPartitionResult struct {
	Result
	Cursors map[string]Cursor
}

type MySQLPartitionRunner interface {
	Run(context.Context) (MySQLPartitionResult, error)
	Stop()
	Wait(context.Context) error
}

type MySQLPartitionAPI interface {
	Acquire(context.Context, *sql.Conn, Target, string) (Session, error)
	Release(context.Context, *sql.Conn, Session) error
	Plan(context.Context, *sql.Conn, Spec, CountRequest) (MySQLPartitionPlan, error)
	NewRun(context.Context, *sql.Conn, MySQLPartitionRequest, MySQLHooks) (MySQLPartitionRunner, error)
	VerifyStopped(context.Context, *sql.Conn, Prior) (Proof, error)
}

var _ MySQLPartitionAPI = MySQLPartitionEngine{}

const (
	mysqlPartitionsQuery = `SELECT PARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION,SUBPARTITION_NAME
 FROM information_schema.PARTITIONS
 WHERE TABLE_SCHEMA=? AND TABLE_NAME=?
 ORDER BY PARTITION_ORDINAL_POSITION,PARTITION_NAME`
)

func partitionInnoDBCatalog(version string) (catalog string, legacy bool, ok bool) {
	v := strings.ToLower(version)
	switch {
	case strings.Contains(v, "tidb"), strings.Contains(v, "oceanbase"), strings.Contains(v, "mariadb"):
		return "", false, false
	case strings.HasPrefix(v, "5.7."):
		return "INNODB_SYS_TABLES", true, true
	case strings.HasPrefix(v, "8."):
		return "INNODB_TABLES", false, true
	default:
		return "", false, false
	}
}

func inspectPartitionCatalog(ctx context.Context, q mysqlQuery, t Target, catalog string, legacy bool) ([]string, map[string]int64, string, string, error) {
	partRows, err := q.QueryContext(ctx, mysqlPartitionsQuery, t.Schema, t.Table)
	if err != nil {
		return nil, nil, "", "", sessionError(ctx, ErrStructure)
	}
	defer partRows.Close()

	var partitions []string
	byLower := map[string]string{}
	var shape string
	for partRows.Next() {
		var part, method, expr, sub sql.NullString
		if partRows.Scan(&part, &method, &expr, &sub) != nil {
			return nil, nil, "", "", ErrStructure
		}
		if !part.Valid || sub.Valid || !method.Valid || method.String == "" ||
			!sessionIdentifier.MatchString(part.String) || len(partitions) >= 8192 {
			return nil, nil, "", "", ErrStructure
		}
		lower := strings.ToLower(part.String)
		if _, dup := byLower[lower]; dup {
			return nil, nil, "", "", ErrStructure
		}
		next := method.String + "\x00" + expr.String
		if shape != "" && shape != next {
			return nil, nil, "", "", ErrStructure
		}
		shape = next
		byLower[lower] = part.String
		partitions = append(partitions, part.String)
	}
	if partRows.Err() != nil || partRows.Close() != nil || len(partitions) == 0 {
		return nil, nil, "", "", ErrStructure
	}

	prefix := t.Schema + "/" + t.Table + "#"
	idRows, err := q.QueryContext(ctx, "SELECT NAME,TABLE_ID FROM information_schema."+catalog+" WHERE LEFT(NAME, ?) = BINARY ?", len(prefix), prefix)
	if err != nil {
		return nil, nil, "", "", sessionError(ctx, ErrIdentity)
	}
	defer idRows.Close()

	tableIDs := make(map[string]int64, len(partitions))
	seenID := make(map[int64]bool, len(partitions))
	for idRows.Next() {
		var name string
		var physical int64
		if idRows.Scan(&name, &physical) != nil || physical <= 0 || !strings.HasPrefix(name, prefix) {
			return nil, nil, "", "", ErrIdentity
		}
		rest := name[len(prefix):]
		var partRaw string
		switch {
		case strings.HasPrefix(rest, "p#"):
			partRaw = rest[2:]
		case legacy && strings.HasPrefix(rest, "P#"):
			partRaw = rest[2:]
		default:
			return nil, nil, "", "", ErrIdentity
		}
		// Reject subpartition (#SP#/#sp#) or temporary (#TMP#) entries.
		if partRaw == "" || strings.ContainsRune(partRaw, '#') {
			return nil, nil, "", "", ErrIdentity
		}
		canonical, ok := byLower[strings.ToLower(partRaw)]
		if !ok {
			return nil, nil, "", "", ErrIdentity
		}
		if _, dup := tableIDs[canonical]; dup || seenID[physical] {
			return nil, nil, "", "", ErrIdentity
		}
		tableIDs[canonical] = physical
		seenID[physical] = true
	}
	if idRows.Err() != nil || idRows.Close() != nil || len(tableIDs) != len(partitions) {
		return nil, nil, "", "", ErrIdentity
	}
	digest, err := planHash(string(MySQLPartition), partitions, tableIDs)
	if err != nil {
		return nil, nil, "", "", ErrIdentity
	}
	return partitions, tableIDs, shape, digest, nil
}

type partitionPrincipal struct {
	Session
	version, zone, catalog string
	legacy                 bool
}

func inspectPartitionPrincipal(ctx context.Context, q mysqlQuery, target Target) (partitionPrincipal, error) {
	if ctx == nil || q == nil || strings.TrimSpace(target.Resource) == "" || strings.TrimSpace(target.ServerUUID) == "" ||
		!sessionIdentifier.MatchString(target.Schema) || !sessionIdentifier.MatchString(target.Table) {
		return partitionPrincipal{}, ErrIdentity
	}
	var uuid, account, schema, zone, version string
	var id uint64
	var autocommit int
	if err := q.QueryRowContext(ctx, sessionIdentitySQL).Scan(&uuid, &account, &schema, &id, &zone, &version, &autocommit); err != nil {
		return partitionPrincipal{}, sessionError(ctx, ErrIdentity)
	}
	at := strings.LastIndexByte(account, '@')
	if uuid != target.ServerUUID || at <= 0 || at == len(account)-1 || schema != target.Schema || id == 0 ||
		!(target.acceptsZone(zone) || target.unixClock() && zone == "+08:00") || autocommit != 1 {
		return partitionPrincipal{}, ErrIdentity
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(account)))
	if target.AccountDigest != "" && target.AccountDigest != digest {
		return partitionPrincipal{}, ErrIdentity
	}
	catalog, legacy, ok := partitionInnoDBCatalog(version)
	if !ok {
		return partitionPrincipal{}, ErrIdentity
	}
	target.AccountDigest = digest
	return partitionPrincipal{Session: Session{Target: target, ConnectionID: id}, version: version, zone: zone, catalog: catalog, legacy: legacy}, nil
}

// inspectPartitionIdentity pins the authenticated principal and every partition's
// physical InnoDB TABLE_ID. Any DROP/ADD/REORGANIZE/TRUNCATE PARTITION invalidates
// the bound Target.TableID digest immediately.
func inspectPartitionIdentity(ctx context.Context, q mysqlQuery, target Target) (Session, []string, map[string]int64, string, error) {
	current, err := inspectPartitionPrincipal(ctx, q, target)
	if err != nil {
		return Session{}, nil, nil, "", err
	}
	partitions, tableIDs, partShape, tableIDDigest, err := inspectPartitionCatalog(ctx, q, target, current.catalog, current.legacy)
	if err != nil {
		return Session{}, nil, nil, "", err
	}
	if target.TableID != "" && target.TableID != tableIDDigest {
		return Session{}, nil, nil, "", ErrIdentity
	}
	current.Target.TableID = tableIDDigest
	return current.Session, partitions, tableIDs, partShape, nil
}

func checkPartitionWriter(ctx context.Context, q mysqlQuery, writer Session) error {
	if !validSessionLock(writer.LockName) {
		return ErrLock
	}
	session, _, _, _, err := inspectPartitionIdentity(ctx, q, writer.Target)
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

func (MySQLPartitionEngine) Acquire(ctx context.Context, conn *sql.Conn, target Target, name string) (Session, error) {
	if ctx == nil || conn == nil {
		return Session{}, ErrIdentity
	}
	if !validSessionLock(name) {
		return Session{}, ErrLock
	}
	op, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	writer, _, _, _, err := inspectPartitionIdentity(op, conn, target)
	if err != nil {
		return Session{}, err
	}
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
	if err := checkPartitionWriter(op, conn, writer); err != nil {
		return Session{}, errors.Join(ErrLock, err)
	}
	return writer, nil
}

func (MySQLPartitionEngine) Release(ctx context.Context, conn *sql.Conn, writer Session) error {
	if ctx == nil || conn == nil {
		return ErrIdentity
	}
	op, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	if err := checkPartitionWriter(op, conn, writer); err != nil {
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

func (MySQLPartitionEngine) VerifyStopped(ctx context.Context, observer *sql.Conn, prior Prior) (Proof, error) {
	prior.Writers = slices.Clone(prior.Writers)
	proof := Proof{Prior: prior, State: "inconclusive"}
	b := prior.Binding
	if ctx == nil || observer == nil || len(prior.Writers) == 0 || strings.TrimSpace(b.TaskID) == "" ||
		strings.TrimSpace(b.RunID) == "" || strings.TrimSpace(b.UnitID) == "" || b.Epoch == 0 || strings.TrimSpace(b.ApprovedDigest) == "" {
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
	op := ctx
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		op, cancel = context.WithTimeout(ctx, sessionTimeout)
		defer cancel()
	}
	state := "stopped"
	for _, old := range prior.Writers {
		e := observePartitionSession(op, observer, old)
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

func observePartitionSession(ctx context.Context, observer *sql.Conn, old Session) Evidence {
	evidence := func(state, basis string) Evidence {
		return Evidence{Session: old, State: state, Basis: basis, ObservedAt: time.Now().UTC()}
	}
	current, err := inspectPartitionPrincipal(ctx, observer, old.Target)
	if err != nil || current.ConnectionID == old.ConnectionID {
		return evidence("inconclusive", "observer_identity")
	}
	var present, self, transactions, detached int
	var owner sql.NullInt64
	if err := observer.QueryRowContext(ctx, sessionStopSQL, old.ConnectionID, old.ConnectionID, old.LockName, old.ConnectionID).Scan(&present, &self, &transactions, &owner, &detached); err != nil || self != 1 || present < 0 || present > 1 || transactions < 0 || owner.Valid && owner.Int64 <= 0 {
		return evidence("inconclusive", "visibility")
	}
	// Poll only the lightweight session views while a writer might still
	// be active. A positive stop proof also requires the original physical
	// partition IDs, bracketed by the same authenticated observer.
	state, basis := "stopped", "session_transaction_lock_absent"
	switch {
	case owner.Valid && uint64(owner.Int64) == old.ConnectionID:
		state, basis = "active", "writer_lock"
	case transactions != 0:
		state, basis = "active", "transaction"
	case detached != 0:
		state, basis = "inconclusive", "unattributed_transaction"
	case present != 0:
		state, basis = "inconclusive", "connection_id_present"
	default:
		_, _, _, digest, catalogErr := inspectPartitionCatalog(ctx, observer, old.Target, current.catalog, current.legacy)
		if catalogErr != nil || digest != old.Target.TableID {
			state, basis = "inconclusive", "identity_changed"
		}
	}
	after, err := inspectPartitionPrincipal(ctx, observer, old.Target)
	if err != nil || after != current || ctx.Err() != nil {
		return evidence("inconclusive", "identity_changed")
	}
	return evidence(state, basis)
}
