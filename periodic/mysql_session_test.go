package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

// The session fixture implements only the statements expected by each test.
// Any extra query (including retries or KILL) fails the test.
type sessionStep struct {
	query string
	args  []any
	row   []driver.Value
}

func sessionConn(t *testing.T, steps ...sessionStep) *sql.Conn {
	t.Helper()
	t.Cleanup(func() {
		if len(steps) != 0 {
			t.Errorf("%d queries missing, first: %s", len(steps), steps[0].query)
		}
	})
	return newScriptConn(t, &mysqlScript{query: func(q string, args []driver.NamedValue) (driver.Rows, error) {
		t.Helper()
		if len(steps) == 0 {
			t.Fatalf("unexpected query %s", q)
		}
		next := steps[0]
		steps = steps[1:]
		var values []any
		for _, a := range args {
			values = append(values, a.Value)
		}
		if next.query != q || !reflect.DeepEqual(next.args, values) {
			t.Fatalf("got %s %v, want %s %v", q, values, next.query, next.args)
		}
		if next.row == nil {
			return nil, errors.New("private diagnostic")
		}
		return &scriptedRows{names: make([]string, len(next.row)), data: [][]driver.Value{next.row}}, nil
	}})
}

func sessionExpected() Session {
	return Session{Target: Target{Resource: "res", ServerUUID: "server", Schema: "app", Table: "logs", TableID: "77", AccountDigest: fmt.Sprintf("%x", sha256.Sum256([]byte("cleanup@%")))}, ConnectionID: 42, LockName: "cleanup:logs"}
}
func sessionIdentity(id int64) sessionStep {
	return sessionStep{sessionIdentitySQL, nil, []driver.Value{"server", "cleanup@%", "app", id, "+00:00", "8.0.36", int64(1)}}
}
func sessionTable(id int64) sessionStep {
	return sessionStep{"SELECT TABLE_ID FROM information_schema.INNODB_TABLES WHERE NAME = BINARY ?", []any{"app/logs"}, []driver.Value{id}}
}
func sessionLock(q string, n driver.Value) sessionStep {
	return sessionStep{q, []any{"cleanup:logs"}, []driver.Value{n}}
}

func TestSessionAcquireAndRelease(t *testing.T) {
	w := sessionExpected()
	conn := sessionConn(t,
		sessionIdentity(42), sessionTable(77), sessionLock(sessionOwnerSQL, nil), sessionLock("SELECT GET_LOCK(?, 0)", int64(1)),
		sessionIdentity(42), sessionTable(77), sessionLock(sessionOwnerSQL, int64(42)),
		sessionIdentity(42), sessionTable(77), sessionLock(sessionOwnerSQL, int64(42)),
		sessionLock("SELECT RELEASE_LOCK(?)", int64(1)), sessionLock(sessionOwnerSQL, nil))
	target := w.Target
	target.TableID, target.AccountDigest = "", ""
	engine := MySQLEngine{}
	got, err := engine.Acquire(context.Background(), conn, target, w.LockName)
	if err != nil || got != w {
		t.Fatalf("got %+v err=%v", got, err)
	}
	if err := engine.Release(context.Background(), conn, got); err != nil {
		t.Fatal(err)
	}
}
func TestSessionIdentity(t *testing.T) {
	ctx := context.Background()
	w := sessionExpected()
	for _, version := range []string{"5.6.51-log", "5.7.44-log"} {
		t.Run(version, func(t *testing.T) {
			step := sessionIdentity(42)
			step.row[5] = version
			physical := sessionTable(77)
			physical.query = "SELECT TABLE_ID FROM information_schema.INNODB_SYS_TABLES WHERE NAME = BINARY ?"
			err := checkWriter(ctx, sessionConn(t, step, physical, sessionLock(sessionOwnerSQL, int64(42))), w)
			if err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, version := range []string{"5.5.62", "5.6", "5.6.51garbage", "5.6.51-MariaDB", "5.6.51-TiDB", "5.6.51-OceanBase"} {
		t.Run(version, func(t *testing.T) {
			step := sessionIdentity(42)
			step.row[5] = version
			if err := checkWriter(ctx, sessionConn(t, step), w); !errors.Is(err, ErrIdentity) {
				t.Fatalf("unexpected identity result: %v", err)
			}
		})
	}
	for i, value := range []driver.Value{"other", "cleanup@elsewhere", "else", int64(0), "+08:00", "5.7.25-TiDB", int64(0)} {
		t.Run(fmt.Sprintf("column_%d", i), func(t *testing.T) {
			step := sessionIdentity(42)
			step.row[i] = value
			if err := checkWriter(ctx, sessionConn(t, step), w); !errors.Is(err, ErrIdentity) {
				t.Fatalf("unexpected %v", err)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		steps []sessionStep
		want  error
	}{
		{"different_connection", []sessionStep{sessionIdentity(43), sessionTable(77)}, ErrIdentity},
		{"rebuilt_table", []sessionStep{sessionIdentity(42), sessionTable(99)}, ErrIdentity},
		{"owner_changed", []sessionStep{sessionIdentity(42), sessionTable(77), sessionLock(sessionOwnerSQL, int64(43))}, ErrLock},
		{"lock_gone", []sessionStep{sessionIdentity(42), sessionTable(77), sessionLock(sessionOwnerSQL, nil)}, ErrLock},
		{"recursive_lock", []sessionStep{sessionIdentity(42), sessionTable(77), sessionLock(sessionOwnerSQL, int64(42)), sessionLock("SELECT RELEASE_LOCK(?)", int64(1)), sessionLock(sessionOwnerSQL, int64(42))}, ErrLock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := (MySQLEngine{}).Release(ctx, sessionConn(t, tc.steps...), w); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
}
func TestSessionAcquireDenied(t *testing.T) {
	w := sessionExpected()
	for _, tc := range []struct {
		name string
		tail []sessionStep
	}{
		{"existing", []sessionStep{sessionLock(sessionOwnerSQL, int64(42))}},
		{"busy", []sessionStep{sessionLock(sessionOwnerSQL, nil), sessionLock("SELECT GET_LOCK(?, 0)", int64(0))}},
		{"io", []sessionStep{sessionLock(sessionOwnerSQL, nil), {"SELECT GET_LOCK(?, 0)", []any{w.LockName}, nil}}},
		{"post_check", []sessionStep{sessionLock(sessionOwnerSQL, nil), sessionLock("SELECT GET_LOCK(?, 0)", int64(1)), sessionIdentity(42), sessionTable(77), sessionLock(sessionOwnerSQL, nil)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := sessionConn(t, append([]sessionStep{sessionIdentity(42), sessionTable(77)}, tc.tail...)...)
			got, err := (MySQLEngine{}).Acquire(context.Background(), conn, w.Target, w.LockName)
			if !errors.Is(err, ErrLock) || got != (Session{}) {
				t.Fatalf("got %+v %v", got, err)
			}
		})
	}
}

func sessionPrior() Prior {
	return Prior{Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: "digest"}, Writers: []Session{sessionExpected()}}
}
func sessionObservation(id uint64, row ...driver.Value) sessionStep {
	if len(row) == 4 {
		row = append(row, int64(0))
	}
	return sessionStep{sessionStopSQL, []any{id, id, "cleanup:logs", id}, row}
}
func TestSessionStopEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, state string
		steps       []sessionStep
	}{
		{"gone", "stopped", []sessionStep{sessionObservation(42, int64(0), int64(1), int64(0), nil)}},
		{"new_owner", "stopped", []sessionStep{sessionObservation(42, int64(0), int64(1), int64(0), int64(44))}},
		{"old_lock", "active", []sessionStep{sessionObservation(42, int64(1), int64(1), int64(0), int64(42))}},
		{"pending_tx", "active", []sessionStep{sessionObservation(42, int64(0), int64(1), int64(1), nil)}},
		{"detached", "inconclusive", []sessionStep{sessionObservation(42, int64(0), int64(1), int64(0), nil, int64(1))}},
		{"id_reuse", "inconclusive", []sessionStep{sessionObservation(42, int64(1), int64(1), int64(0), nil)}},
		{"rebuild", "inconclusive", []sessionStep{sessionObservation(42, int64(0), int64(1), int64(0), nil)}},
		{"visibility", "inconclusive", []sessionStep{sessionObservation(42, int64(0), int64(0), int64(0), nil)}},
		{"denied", "inconclusive", []sessionStep{sessionObservation(42)}},
		{"same_session", "inconclusive", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := int64(41)
			if tc.name == "same_session" {
				id = 42
			}
			steps := append([]sessionStep{sessionIdentity(id), sessionTable(77)}, tc.steps...)
			if tc.name != "denied" && tc.name != "visibility" && tc.name != "same_session" {
				table := int64(77)
				if tc.name == "rebuild" {
					table = 78
				}
				steps = append(steps, sessionIdentity(id), sessionTable(table))
			}
			prior := sessionPrior()
			proof, err := (MySQLEngine{}).VerifyStopped(context.Background(), sessionConn(t, steps...), prior)
			if (tc.state == "inconclusive") != errors.Is(err, ErrStopProof) || proof.State != tc.state || len(proof.Evidence) != 1 {
				t.Fatalf("proof=%+v err=%v", proof, err)
			}
			e := proof.Evidence[0]
			if e.State != tc.state || e.Session != prior.Writers[0] || e.Basis == "" || e.ObservedAt.IsZero() {
				t.Fatalf("evidence=%+v", e)
			}
		})
	}
}
func TestSessionStopRequiresCompleteList(t *testing.T) {
	engine := MySQLEngine{}
	ctx := context.Background()
	conn := sessionConn(t)
	for _, change := range []func(*Prior){
		func(p *Prior) { p.Binding.Epoch = 0 },
		func(p *Prior) { p.Writers = nil },
		func(p *Prior) { p.Writers[0].Target.AccountDigest = "" },
		func(p *Prior) { p.Writers[0].Target.TableID = "" },
		func(p *Prior) { p.Writers = append(p.Writers, p.Writers[0]) },
	} {
		prior := sessionPrior()
		change(&prior)
		if p, err := engine.VerifyStopped(ctx, conn, prior); p.State != "inconclusive" || !errors.Is(err, ErrStopProof) {
			t.Fatalf("%v %v", p, err)
		}
	}
	prior := sessionPrior()
	second := prior.Writers[0]
	second.ConnectionID = 43
	prior.Writers = append(prior.Writers, second)
	conn = sessionConn(t, sessionIdentity(41), sessionTable(77), sessionObservation(42, int64(0), int64(1), int64(0), nil), sessionIdentity(41), sessionTable(77),
		sessionIdentity(41), sessionTable(77), sessionObservation(43))
	p, err := engine.VerifyStopped(ctx, conn, prior)
	if p.State != "inconclusive" || !errors.Is(err, ErrStopProof) || len(p.Evidence) != 2 || p.Evidence[0].State != "stopped" {
		t.Fatalf("proof=%+v err=%v", p, err)
	}
}
