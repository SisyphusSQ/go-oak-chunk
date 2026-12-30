//go:build obmarkerlab

package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// OBMarkerLabStep is compiled only for the isolated experiment harness.
// The harness supplies an acquired synthetic writer. One invocation is one
// transaction. It never issues a permit, executes DML or commits. A marker
// mismatch is an observation here, never an authorization to continue a job.
func OBMarkerLabStep(ctx context.Context, w Session, pk, end string) (value string, err error) {
	if w.obConn == nil || w.OBRoute.Proxy == 0 || w.Target.TableID == "" || w.Target.AccountDigest == "" ||
		!sessionIdentifier.MatchString(pk) || !sessionIdentifier.MatchString(w.Target.Schema) || !sessionIdentifier.MatchString(w.Target.Table) {
		return "", ErrIdentity
	}
	switch end {
	case "pin", "repeat", "before_table", "table", "account", "safety", "full":
	default:
		return "", ErrStructure
	}
	op, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	j := obJob{conn: w.obConn}
	j.isolation, err = j.idleIsolation(op)
	if err != nil {
		return "", err
	}
	if err = obProofContextErr(op); err != nil {
		return "", err
	}
	// Keep the transaction owner alive through explicit rollback even when
	// the observation deadline expires, as in obPrepareTx.
	txCtx, stopTx := transactionContext(op, 5*time.Second)
	defer stopTx()
	j.tx, err = j.conn.BeginTx(txCtx, &sql.TxOptions{Isolation: j.isolation})
	if err != nil {
		return "", err
	}
	defer func() {
		if j.tx.Rollback() != nil {
			value = ""
			err = errors.Join(err, ErrRollback)
			return
		}
		// A timed-out observation is unusable even when cleanup succeeds.
		// Never start a new check after cancellation of the outer window.
		if e := obProofContextErr(op); e != nil {
			value = ""
			err = errors.Join(err, e)
		}
		if e := obProofContextErr(ctx); e != nil {
			value = ""
			err = errors.Join(err, e)
			return
		}
		idleCtx, stopIdle := context.WithTimeout(ctx, 5*time.Second)
		defer stopIdle()
		if _, e := obIdleIsolation(idleCtx, j.conn); e != nil {
			value = ""
			err = errors.Join(err, e)
		}
	}()
	plan := Plan{Spec: Spec{Target: w.Target}, PK: []Column{{Name: pk}}}
	if err = pinPage(op, j.tx, plan); err != nil {
		return "", err
	}
	pinned, err := j.checkTxBinding(op, 0, "ob_tx_binding")
	if err != nil {
		return "", err
	}
	if end == "pin" {
		return "one", nil
	}
	if end == "repeat" {
		return labObserveMarker(op, j.tx)
	}
	route, err := readOBTxRoute(op, j.tx, "ob_route_read")
	if err != nil || !w.OBRoute.Matches(route) || pinned != route.Backend {
		return "", errors.Join(err, ErrIdentity)
	}
	session, err := obInspectSession(op, j.tx, w.Target, w.Worker)
	if err != nil || session.Target != w.Target || session.ConnectionID != pinned {
		return "", errors.Join(err, ErrIdentity)
	}
	if end == "before_table" {
		return labObserveMarker(op, j.tx)
	}
	if _, err = obCheckTableID(op, j.tx, w.Target); err != nil {
		return "", err
	}
	if end == "table" {
		return labObserveMarker(op, j.tx)
	}
	if end == "account" {
		var account string
		if err = j.tx.QueryRowContext(op, "SELECT CURRENT_USER()").Scan(&account); err != nil || fmt.Sprintf("%x", sha256.Sum256([]byte(account))) != w.Target.AccountDigest {
			return "", ErrIdentity
		}
		return labObserveMarker(op, j.tx)
	}
	if err = obCheckSafety(op, j.tx, w.Target); err != nil {
		return "", err
	}
	if end == "safety" {
		return labObserveMarker(op, j.tx)
	}
	// Preserve the original second state and warnings query before the marker.
	b, err := readOBBinding(op, j.tx, true)
	if err != nil && b.reason != "marker_value" {
		return "", err
	}
	if !b.observed || b.txID != j.txID || b.backend != pinned || b.isolation != j.isolation {
		return "", ErrIdentity
	}
	return labMarkerValue(b.marker)
}

func labObserveMarker(ctx context.Context, tx *sql.Tx) (string, error) {
	var name, source, modified, flags string
	var value sql.NullString
	if err := obBindingRow(ctx, tx, obTxMarkerSQL, &name, &value, &source, &modified, &flags); err != nil {
		return "", err
	}
	if err := obProofContextErr(ctx); err != nil {
		return "", err
	}
	return labMarkerValue(classifyOBMarker(name, value, source, modified, strings.Join(strings.Fields(flags), " ")))
}

func labMarkerValue(m obMarkerProof) (string, error) {
	if m.name != "match" || m.source != "match" || m.flags != "match" || m.value == "" {
		return "", ErrIdentity
	}
	return m.value, nil
}
