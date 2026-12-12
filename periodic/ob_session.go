package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	obTenantSQL   = "SELECT COUNT(*) FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE='USER' AND TENANT_ID=? AND COMPATIBILITY_MODE='MYSQL'"
	obIdentitySQL = "SELECT VERSION(),effective_tenant_id(),CURRENT_USER(),DATABASE(),CONNECTION_ID(),@@session.foreign_key_checks,@@SESSION.sql_mode"
	obLimitsSQL   = "SELECT @@time_zone,@@ob_query_timeout,@@ob_trx_timeout,@@ob_trx_idle_timeout,@@ob_trx_lock_timeout,@@autocommit"
	obTableIDSQL  = "SELECT IF(COUNT(DISTINCT TABLE_ID)=1,MIN(TABLE_ID),0) FROM oceanbase.DBA_OB_TABLE_LOCATIONS WHERE BINARY DATABASE_NAME=BINARY ? AND BINARY TABLE_NAME=BINARY ? AND TABLE_TYPE='USER TABLE'"
	obStopSQL     = "SELECT COUNT(CASE WHEN ID=? THEN 1 END),COUNT(CASE WHEN ID=CONNECTION_ID() THEN 1 END) FROM oceanbase.GV$OB_PROCESSLIST WHERE ID IN (?,CONNECTION_ID())"
)

var obRelease = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+-OceanBase(_CE)?-v4\.[23]\.[0-9]+(\.[0-9]+)?$`)

func obInspect(ctx context.Context, q mysqlQuery, t Target, worker string) (Session, error) {
	if strings.TrimSpace(t.Resource) == "" || !sessionIdentifier.MatchString(t.Schema) || !sessionIdentifier.MatchString(t.Table) {
		return Session{}, ErrIdentity
	}
	var variable, mode, version, account, schema, sqlMode, zone string
	var tenant, table, query, trx, idle, lock int64
	var id uint64
	var fk, autocommit int
	if q.QueryRowContext(ctx, "SHOW VARIABLES LIKE 'ob_compatibility_mode'").Scan(&variable, &mode) != nil || variable != "ob_compatibility_mode" || mode != "MYSQL" ||
		q.QueryRowContext(ctx, obIdentitySQL).Scan(&version, &tenant, &account, &schema, &id, &fk, &sqlMode) != nil ||
		!obRelease.MatchString(version) || tenant <= 1000 || tenant%2 != 0 || t.ServerUUID != "ob-tenant:bound-target:"+strconv.FormatInt(tenant, 10) || schema != t.Schema || id == 0 || fk != 1 || strings.Contains(strings.ToUpper(sqlMode), "ANSI_QUOTES") {
		return Session{}, sessionError(ctx, ErrIdentity)
	}
	var tenants int
	if q.QueryRowContext(ctx, obTenantSQL, tenant).Scan(&tenants) != nil || tenants != 1 {
		return Session{}, sessionError(ctx, ErrIdentity)
	}
	if q.QueryRowContext(ctx, obLimitsSQL).Scan(&zone, &query, &trx, &idle, &lock, &autocommit) != nil || zone != "+00:00" || autocommit != 1 || query < 1 || query > 3000000 || trx < 1 || trx > 3000000 || idle < 1 || idle > 3000000 || lock < 1 || lock > 1000000 {
		return Session{}, sessionError(ctx, ErrIdentity)
	}
	user, host, ok := strings.Cut(account, "@")
	if !ok || user == "" || host == "" || strings.ContainsAny(user+host, "'\x60\\\x00\r\n@") {
		return Session{}, ErrIdentity
	}
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(account)))
	if t.AccountDigest != "" && hash != t.AccountDigest {
		return Session{}, ErrIdentity
	}
	if q.QueryRowContext(ctx, obTableIDSQL, t.Schema, t.Table).Scan(&table) != nil || table <= 0 {
		return Session{}, sessionError(ctx, ErrIdentity)
	}
	key := strconv.FormatInt(table, 10)
	if t.TableID != "" && key != t.TableID {
		return Session{}, ErrIdentity
	}
	t.TableID, t.AccountDigest = key, hash
	return Session{Target: t, ConnectionID: id, Worker: worker}, nil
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
	return obInspect(op, c, t, worker)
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
	t := prior.Writers[0].Target
	for _, w := range prior.Writers {
		if w.Target != t || t.TableID == "" || t.AccountDigest == "" || w.LockName != "" || w.Worker == "" || w.ConnectionID == 0 || ids[w.ConnectionID] {
			return proof, ErrStopProof
		}
		ids[w.ConnectionID] = true
	}
	before, err := obInspect(op, c, t, "observer")
	if err != nil || ids[before.ConnectionID] {
		return proof, sessionError(op, ErrStopProof)
	}
	state := "stopped"
	for _, w := range prior.Writers {
		var seen, self, warnings int
		e := Evidence{Session: w, State: "inconclusive", Basis: "visibility"}
		if c.QueryRowContext(op, obStopSQL, w.ConnectionID, w.ConnectionID).Scan(&seen, &self) == nil && self == 1 && seen >= 0 && c.QueryRowContext(op, "SHOW COUNT(*) WARNINGS").Scan(&warnings) == nil && warnings == 0 {
			if seen == 0 {
				e.State, e.Basis = "stopped", "tenant_session_absent"
			} else if seen == 1 {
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
