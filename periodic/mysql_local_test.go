//go:build goc_mysql_local && (darwin || linux)

package periodic

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	"github.com/go-sql-driver/mysql"
)

// This test accepts no DSN. A fresh private datadir and Unix-only server
// belong to this process; never use another server, even for setup.
type localServer struct {
	socket, data string
	target       Target
	admin        *sql.Conn
}

func (s localServer) connect(t *testing.T, user, schema string) *sql.Conn {
	t.Helper()
	cfg := mysql.NewConfig()
	cfg.User = user
	cfg.DBName = schema
	cfg.Net, cfg.Addr = "unix", s.socket
	cfg.ParseTime = true
	cfg.Timeout = time.Second
	cfg.ReadTimeout = 8 * time.Second
	cfg.WriteTimeout = 5 * time.Second
	cfg.Params = map[string]string{"time_zone": "'+00:00'"}
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxIdleConns(0)
	t.Cleanup(func() { db.Close() })
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	var dir, sock string
	var isolated int
	if err = c.QueryRowContext(context.Background(), "SELECT @@datadir,@@socket,@@skip_networking").Scan(&dir, &sock, &isolated); err != nil || filepath.Clean(dir) != s.data || sock != s.socket || isolated != 1 {
		t.Fatalf("wrong instance: %v", err)
	}
	return c
}

func startLocal(t *testing.T) localServer {
	t.Helper()
	binary, err := exec.LookPath("mysqld")
	if err != nil {
		t.Fatal(err)
	}
	binary, err = filepath.EvalSymlinks(binary)
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Dir(filepath.Dir(binary))
	dir, err := os.MkdirTemp("/tmp", "goc-local-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	s := localServer{socket: filepath.Join(dir, "mysql.sock"), data: filepath.Join(dir, "datadir")}
	args := []string{"--no-defaults", "--basedir=" + base, "--datadir=" + s.data, "--socket=" + s.socket, "--pid-file=" + filepath.Join(dir, "server.pid"), "--tmpdir=" + dir, "--skip-networking", "--skip-log-bin", "--loose-mysqlx=OFF", "--secure-file-priv=NULL", "--innodb-buffer-pool-size=64M", "--default-time-zone=+00:00", "--performance-schema=OFF", "--log-error=" + filepath.Join(dir, "server.log")}
	command := func(extra ...string) *exec.Cmd {
		cmd := exec.Command(binary, append(args, extra...)...)
		cmd.Dir = dir
		cmd.Env = []string{"HOME=" + dir, "TMPDIR=" + dir, "PATH=/usr/bin:/bin"}
		return cmd
	}
	if err := command("--initialize-insecure").Run(); err != nil {
		t.Fatalf("isolated init failed: %v", err)
	}
	server := command()
	if err = server.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = server.Wait(); close(done) }()
	t.Cleanup(func() {
		_ = server.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			_ = server.Process.Kill()
			<-done
			t.Error("isolated shutdown timed out")
		}
	})
	deadline := time.Now().Add(25 * time.Second)
	for {
		select {
		case <-done:
			t.Fatal("isolated mysqld exited")
		default:
		}
		if _, err := os.Stat(s.socket); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("server startup timeout")
		}
		time.Sleep(50 * time.Millisecond)
	}
	admin := s.connect(t, "root", "")
	var version string
	if err = admin.QueryRowContext(context.Background(), "SELECT VERSION(),@@server_uuid").Scan(&version, &s.target.ServerUUID); err != nil {
		t.Fatal(err)
	}
	t.Logf("version=%s private datadir verified, skip_networking=1", version)
	localExec(t, admin, "CREATE DATABASE goc_local CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")
	s.target.Resource, s.target.Schema = "isolated", "goc_local"
	s.admin = s.connect(t, "root", s.target.Schema)
	return s
}

func localExec(t *testing.T, c *sql.Conn, q string, a ...any) {
	t.Helper()
	if _, err := c.ExecContext(context.Background(), q, a...); err != nil {
		t.Fatal(err)
	}
}
func localInt(t *testing.T, c *sql.Conn, q string, a ...any) int64 {
	t.Helper()
	var i int64
	if err := c.QueryRowContext(context.Background(), q, a...).Scan(&i); err != nil {
		t.Fatal(err)
	}
	return i
}

func (s localServer) table(t *testing.T, name, pk string) Spec {
	t.Helper()
	localExec(t, s.admin, "CREATE TABLE "+quoted(name)+" (id "+pk+" PRIMARY KEY, tenant INT NOT NULL, ts DATETIME(6) NOT NULL, flag INT NOT NULL DEFAULT 1, INDEX idx_ts(tenant,ts)) ENGINE=InnoDB")
	target := s.target
	target.Table = name
	return Spec{Target: target, Strategy: MySQLTime, TimeColumn: "ts", CutoffUTC: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Filters: []Filter{{Field: "tenant", Op: "=", ValueType: "integer", Values: []string{"7"}}, {Field: "flag", Op: "IN", ValueType: "integer", Values: []string{"1", "2"}}}}
}
func (s localServer) plan(t *testing.T, spec Spec, cap int64) Plan {
	t.Helper()
	start := time.Now()
	p, err := (MySQLEngine{}).Plan(context.Background(), s.admin, spec, CountRequest{Cap: cap, Timeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("plan %s: %v", spec.Target.Table, err)
	}
	t.Logf("table=%s index=%s cap=%d limit=%d count=%s/%d elapsed=%v", spec.Target.Table, p.Index, cap, cap+1, p.Count.State, p.Count.Rows, time.Since(start))
	return p
}

func (s localServer) writer(t *testing.T, p Plan) (*sql.Conn, MySQLRequest) {
	t.Helper()
	c := s.connect(t, "root", s.target.Schema)
	if p.Spec.Target.unixClock() {
		localExec(t, c, "SET time_zone='+08:00'")
	}
	w, err := (MySQLEngine{}).Acquire(context.Background(), c, p.Spec.Target, "isolated:"+p.Spec.Target.Table)
	if err != nil {
		t.Fatal(err)
	}
	rows := int64(100000)
	duration := time.Minute
	return c, MySQLRequest{Plan: p, Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}, Writer: w, Window: Window{Unlimited: true}, Remaining: Limits{BatchSize: 2, RowsPerSec: 10000, Rows: &rows, Duration: &duration, Statement: 3 * time.Second, Receipt: time.Second}, NextNumber: 1, Lag: LagAdmission{Mode: LagRequired, EvidenceRef: "isolated", PolicyEnabled: true, InventoryVerified: true, ReplicaCount: 1}}
}

type localEvents struct {
	order         []string
	pending, peak int
	receipts      []Receipt
}

func (e *localEvents) hooks() MySQLHooks {
	return MySQLHooks{
		LagGuard: func(context.Context, oak.ControlledBatch) error { e.order = append(e.order, "lag"); return nil },
		BeforeBatch: func(context.Context, Batch) error {
			e.pending++
			e.peak = max(e.pending, e.peak)
			e.order = append(e.order, "prepare")
			return nil
		},
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			e.order = append(e.order, "register", "authorize")
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(_ context.Context, r Receipt) error {
			e.order = append(e.order, "receipt")
			e.pending--
			e.receipts = append(e.receipts, r)
			return nil
		},
	}
}

func localRunner(t *testing.T, c *sql.Conn, req MySQLRequest, h MySQLHooks) Runner {
	t.Helper()
	r, err := (MySQLEngine{}).NewRun(context.Background(), c, req, h)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestIsolatedMySQL(t *testing.T) {
	s := startLocal(t)
	ctx := context.Background()
	e := MySQLEngine{}
	t.Run("counts_and_resume", func(t *testing.T) {
		spec := s.table(t, "events", "BIGINT UNSIGNED")
		localExec(t, s.admin, "INSERT INTO events (id,tenant,ts) VALUES (1,7,'2025-12-31 23:59:59.123456'),(2,7,'2025-12-31 23:59:59.123456'),(9223372036854775808,7,'2025-12-31 23:59:59.123456'),(18446744073709551615,7,'2025-12-31 23:59:59.123456'),(5,7,'2026-01-01'),(6,8,'2025-01-01')")
		p := s.plan(t, spec, 4)
		less := s.plan(t, spec, 3)
		if p.Count.State != "exact" || less.Count.State != "at_least" || p.Count.Rows != 4 || less.Count.Rows != 4 || p.Digest != less.Digest {
			t.Fatal("unexpected counts")
		}
		c, req := s.writer(t, p)
		*req.Remaining.Rows = 2
		var log localEvents
		run := localRunner(t, c, req, log.hooks())
		r, err := run.Run(ctx)
		if err != nil || r.ConfirmedRows != 2 || r.DurableCursor == nil {
			t.Fatalf("first=%+v err=%v", r, err)
		}
		if _, err = run.Run(ctx); !errors.Is(err, oak.ErrExecutorAlreadyRun) {
			t.Fatal(err)
		}
		if err = e.Release(ctx, c, req.Writer); err != nil {
			t.Fatal(err)
		}
		old := Prior{Binding: req.Binding, Writers: []Session{req.Writer}}
		proof, err := e.VerifyStopped(ctx, s.admin, old)
		if proof.State == "stopped" {
			t.Fatal("open connection claimed stopped")
		}
		t.Logf("unlocked live session=%d state=%s reason=%s", req.Writer.ConnectionID, proof.State, proof.Evidence[0].Basis)
		if err = c.Close(); err != nil {
			t.Fatal(err)
		}
		c, req = s.writer(t, p)
		deadline := time.Now().Add(2 * time.Second)
		for {
			proof, err = e.VerifyStopped(ctx, s.admin, old)
			if err == nil && proof.State == "stopped" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("proof=%+v err=%v", proof, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
		req.Resume = r.DurableCursor
		req.NextNumber = r.DurableCursor.Number + 1
		req.Confirmed = 2
		req.Binding.Epoch++
		req.Remaining.BatchSize = 1
		*req.Remaining.Rows = 2
		req.Window = Window{Start: time.Now().UTC().Add(-time.Minute), End: time.Now().UTC().Add(time.Minute)}
		r, err = localRunner(t, c, req, log.hooks()).Run(ctx)
		if err != nil || r.ConfirmedRows != 4 || r.DurableCursor == nil || string(r.DurableCursor.Key[0]) != "18446744073709551615" {
			t.Fatalf("resume=%+v err=%v", r, err)
		}
		if log.peak != 1 || log.pending != 0 || len(log.receipts) != 3 || localInt(t, c, "SELECT CONNECTION_ID()") != int64(req.Writer.ConnectionID) || localInt(t, s.admin, "SELECT COUNT(*) FROM events") != 2 || localInt(t, s.admin, "SELECT COUNT(*) FROM events WHERE id IN (5,6)") != 2 {
			t.Fatal("writer or row drift")
		}
		if err = e.Release(ctx, c, req.Writer); err != nil {
			t.Fatal(err)
		}
		t.Logf("writers=%d -> %d proof=%s peak=%d confirmed=%d kept=[5,6] order=%v", old.Writers[0].ConnectionID, req.Writer.ConnectionID, proof.State, log.peak, r.ConfirmedRows, log.order)
	})
	t.Run("admission_and_privileges", func(t *testing.T) {
		spec := s.table(t, "admission", "BIGINT")
		localExec(t, s.admin, "INSERT INTO admission(id,tenant,ts) VALUES(1,7,'2025-12-31')")
		localExec(t, s.admin, "CREATE USER 'reader'@'localhost'")
		localExec(t, s.admin, "GRANT SELECT ON goc_local.* TO 'reader'@'localhost'")
		reader := s.connect(t, "reader", s.target.Schema)
		if _, err := e.Plan(ctx, reader, spec, CountRequest{Cap: 1, Timeout: time.Second}); !errors.Is(err, ErrIdentity) {
			t.Fatalf("unprivileged inspect=%v", err)
		}
		localExec(t, s.admin, "GRANT PROCESS ON *.* TO 'reader'@'localhost'")
		limited := s.connect(t, "reader", s.target.Schema)
		if _, err := e.Plan(ctx, limited, spec, CountRequest{Cap: 1, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("hidden children/trigger visibility=%v", err)
		}
		p := s.plan(t, spec, 1)
		c, req := s.writer(t, p)
		before := localDeletes(t, c)
		for _, strategy := range []Strategy{MySQLPrimary, TiDBTuple, OBPartition, "invalid"} {
			bad := spec
			bad.Strategy = strategy
			if _, err := e.Plan(ctx, c, bad, CountRequest{Cap: 1, Timeout: time.Second}); !errors.Is(err, ErrPlan) {
				t.Fatal(strategy, err)
			}
		}
		bad := spec
		bad.Filters = []Filter{{Field: "id", Op: "IN", ValueType: "integer"}}
		if _, err := e.Plan(ctx, c, bad, CountRequest{Cap: 1, Timeout: time.Second}); !errors.Is(err, ErrPlan) {
			t.Fatal(err)
		}
		prior := Prior{Binding: req.Binding, Writers: []Session{req.Writer}}
		proof, err := e.VerifyStopped(ctx, s.admin, prior)
		if err != nil || proof.State != "active" {
			t.Fatal(proof, err)
		}
		for _, obs := range []*sql.Conn{reader, limited} {
			proof, err = e.VerifyStopped(ctx, obs, prior)
			if !errors.Is(err, ErrStopProof) || proof.State != "inconclusive" {
				t.Fatal(proof, err)
			}
		}
		var events localEvents
		run := localRunner(t, c, req, events.hooks())
		localExec(t, s.admin, "CREATE TRIGGER deny_delete BEFORE DELETE ON admission FOR EACH ROW SET @t = 1")
		r, err := run.Run(ctx)
		if !errors.Is(err, ErrStructure) || r.Effect != NoWrite {
			t.Fatal(r, err)
		}
		localExec(t, s.admin, "DROP TRIGGER deny_delete")
		run = localRunner(t, c, req, events.hooks())
		localExec(t, s.admin, "ALTER TABLE admission ENGINE=InnoDB")
		r, err = run.Run(ctx)
		if !errors.Is(err, ErrIdentity) || r.Effect != NoWrite || localDeletes(t, c) != before || localInt(t, c, "SELECT COUNT(*) FROM admission") != 1 {
			t.Fatal(r, err)
		}
		proof, err = e.VerifyStopped(ctx, s.admin, prior)
		if !errors.Is(err, ErrStopProof) || proof.State != "inconclusive" {
			t.Fatal(proof, err)
		}
		t.Logf("bad strategy/filter=ErrPlan limited grants=ErrIdentity/ErrStructure trigger=ErrStructure rebuild=ErrIdentity deletes=0 active=active restricted/drift=%s", proof.State)
		// Rebuild invalidated the identity. Discard this writer rather than release it by name.
		if err = c.Close(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("bounded_timeout", func(t *testing.T) {
		spec := s.table(t, "blocked", "INT")
		localExec(t, s.admin, "INSERT INTO blocked(id,tenant,ts) VALUES(1,7,'2025-12-31')")
		p := s.plan(t, spec, 1)
		c := s.connect(t, "root", s.target.Schema)
		locker := s.connect(t, "root", s.target.Schema)
		localExec(t, locker, "LOCK TABLES blocked WRITE")
		defer localExec(t, locker, "UNLOCK TABLES")
		bounded, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		count, err := boundedCount(bounded, c, p, 1)
		if !errors.Is(err, ErrCount) || count.State != "unavailable" || bounded.Err() == nil {
			t.Fatalf("count=%v err=%v ctx=%v", count, err, bounded.Err())
		}
		t.Logf("cap=1 limit=2 timeout=100ms elapsed=%v state=%s", time.Since(start), count.State)
	})
	for _, strict := range []bool{false, true} {
		t.Run(fmt.Sprintf("recheck_strict_%t", strict), func(t *testing.T) {
			name := fmt.Sprintf("keys_%t", strict)
			spec := s.table(t, name, "VARCHAR(24)")
			spec.RequireFullBatch = strict
			localExec(t, s.admin, "INSERT INTO "+name+" (id,tenant,ts) VALUES('a',7,'2025-12-31 00:00:00.000001'),('B',7,'2025-12-31 00:00:00.000001'),('z',7,'2025-12-31 00:00:00.000001')")
			p := s.plan(t, spec, 10)
			c, req := s.writer(t, p)
			if !strict {
				req.Remaining.BatchSize = 1
			}
			var events localEvents
			hooks := events.hooks()
			hooks.BeforeBatch = func(_ context.Context, b Batch) error {
				if b.Number == 1 {
					localExec(t, s.admin, "UPDATE "+name+" SET flag=0 WHERE id='a'")
				}
				return nil
			}
			before := localDeletes(t, c)
			r, err := localRunner(t, c, req, hooks).Run(ctx)
			n := localInt(t, c, "SELECT COUNT(*) FROM "+name)
			writes := localDeletes(t, c) - before
			if strict {
				if !errors.Is(err, ErrPartialBatch) || r.Effect != RolledBack || n != 3 || writes != 1 || len(events.receipts) != 0 {
					t.Fatalf("strict result=%+v err=%v n=%d writes=%d", r, err, n, writes)
				}
			} else {
				if err != nil || r.ConfirmedRows != 2 || writes != 3 || n != 1 || len(events.receipts) != 3 || events.receipts[0].AffectedRows != 0 || localInt(t, c, "SELECT COUNT(*) FROM "+name+" WHERE id='a' AND flag=0") != 1 {
					t.Fatalf("result=%+v err=%v n=%d writes=%d", r, err, n, writes)
				}
				for i, k := range []string{"a", "B", "z"} {
					if string(events.receipts[i].Batch.Next.Key[0]) != k {
						t.Fatal("wrong collation order")
					}
				}
			}
			t.Logf("candidate a filtered after read; strict=%v deletes=%d receipts=%d confirmed=%d kept=%d", strict, writes, len(events.receipts), r.ConfirmedRows, n)
			if err = e.Release(ctx, c, req.Writer); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("receipt_reconciliation", func(t *testing.T) {
		spec := s.table(t, "receipts", "BIGINT")
		localExec(t, s.admin, "INSERT INTO receipts(id,tenant,ts) VALUES(1,7,'2025-12-31'),(2,7,'2025-12-31'),(3,7,'2025-12-31')")
		localExec(t, s.admin, "CREATE TABLE ledger (batch INT PRIMARY KEY, confirmed BIGINT NOT NULL, cursor_id BIGINT NOT NULL) ENGINE=InnoDB")
		localExec(t, s.admin, "CREATE TABLE audit_log (batch INT PRIMARY KEY) ENGINE=InnoDB")
		localExec(t, s.admin, "CREATE TABLE allowance (id INT PRIMARY KEY, remaining INT NOT NULL) ENGINE=InnoDB")
		localExec(t, s.admin, "INSERT INTO allowance VALUES(1,3)")
		p := s.plan(t, spec, 3)
		c, req := s.writer(t, p)
		before := localDeletes(t, c)
		var log localEvents
		h := log.hooks()
		persist := func(ctx context.Context, r Receipt, abort bool) error {
			tx, err := s.admin.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			if _, err = tx.ExecContext(ctx, "INSERT INTO ledger VALUES (?,?,?)", r.Number, r.CommittedRows, string(r.Batch.Next.Key[0])); err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, "UPDATE allowance SET remaining=remaining-? WHERE id=1", r.AffectedRows); err != nil {
				return err
			}
			if abort {
				return errors.New("simulated interruption")
			}
			if _, err = tx.ExecContext(ctx, "INSERT INTO audit_log VALUES(?)", r.Number); err != nil {
				return err
			}
			return tx.Commit()
		}
		h.AfterCommit = func(op context.Context, r Receipt) error {
			if err := persist(op, r, true); err == nil {
				t.Fatal("missing rollback")
			}
			if localInt(t, s.admin, "SELECT COUNT(*) FROM ledger") != 0 || localInt(t, s.admin, "SELECT remaining FROM allowance") != 3 {
				t.Fatal("partial receipt")
			}
			if err := persist(op, r, false); err != nil {
				t.Fatal(err)
			}
			return errors.New("simulated lost receipt response")
		}
		r, err := localRunner(t, c, req, h).Run(ctx)
		if !errors.Is(err, ErrReceipt) || r.Effect != Committed || r.Ack != Unconfirmed || r.ConfirmedRows != 0 || r.DurableCursor != nil || r.LastReceipt == nil || r.CommittedRows != 2 {
			t.Fatalf("result=%+v err=%v", r, err)
		}
		if localInt(t, s.admin, "SELECT COUNT(*) FROM ledger JOIN audit_log USING(batch) WHERE batch=? AND confirmed=? AND cursor_id=?", r.LastReceipt.Number, r.CommittedRows, string(r.LastReceipt.Batch.Next.Key[0])) != 1 || localInt(t, s.admin, "SELECT remaining FROM allowance") != 1 || localDeletes(t, c)-before != 1 || localInt(t, s.admin, "SELECT COUNT(*) FROM receipts") != 1 {
			t.Fatal("reconciliation mismatch")
		}
		t.Log("batch=1 rollback ledger=0 remaining=3; after lost response ledger=1 audit=1 cursor=2 remaining=1 target DELETE=1")
		if err = e.Release(ctx, c, req.Writer); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("server_side_window", func(t *testing.T) {
		spec := s.table(t, "expired", "BIGINT")
		localExec(t, s.admin, "INSERT INTO expired(id,tenant,ts) VALUES(1,7,'2025-12-31')")
		p := s.plan(t, spec, 1)
		c, req := s.writer(t, p)
		page, err := readPage(ctx, c, p, nil, 1)
		if err != nil || len(page) != 1 {
			t.Fatalf("page=%v %v", page, err)
		}
		tx, err := c.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		// Exercise the final SQL guard independently of the earlier client gate.
		past := Window{Start: time.Now().UTC().Add(-time.Hour), End: time.Now().UTC().Add(-time.Minute)}
		n, err := deletePage(ctx, tx, p, page, past)
		if err != nil || n != 0 {
			t.Fatalf("expired window rows=%d err=%v", n, err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if localInt(t, c, "SELECT COUNT(*) FROM expired") != 1 {
			t.Fatal("late delete")
		}
		if err = e.Release(ctx, c, req.Writer); err != nil {
			t.Fatal(err)
		}
		t.Log("server UTC window expired, affected=0 kept=1")
	})
	for _, batch := range []int{100, 500} {
		t.Run(fmt.Sprintf("throughput_%d", batch), func(t *testing.T) {
			name := fmt.Sprintf("bench_%d", batch)
			spec := s.table(t, name, "BIGINT")
			for offset := 0; offset < 2000; offset += 250 {
				var rows []string
				for i := 1; i <= 250; i++ {
					rows = append(rows, fmt.Sprintf("(%d,7,'2025-12-31')", offset+i))
				}
				localExec(t, s.admin, "INSERT INTO "+name+" (id,tenant,ts) VALUES "+strings.Join(rows, ","))
			}
			p := s.plan(t, spec, 2000)
			c, req := s.writer(t, p)
			req.Remaining.BatchSize = batch
			*req.Remaining.Rows = 2000
			var events localEvents
			run := localRunner(t, c, req, events.hooks())
			start := time.Now()
			result, err := run.Run(ctx)
			elapsed := time.Since(start)
			if err != nil || result.ConfirmedRows != 2000 || result.Batches != 2000/batch || events.peak != 1 || localInt(t, c, "SELECT COUNT(*) FROM "+name) != 0 {
				t.Fatalf("run=%+v err=%v", result, err)
			}
			t.Logf("rows=2000 batch=%d elapsed=%s throughput=%.1f rows/s writer=%d peak=%d", batch, elapsed, 2000/elapsed.Seconds(), req.Writer.ConnectionID, events.peak)
			if err = e.Release(ctx, c, req.Writer); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func localDeletes(t *testing.T, c *sql.Conn) int {
	t.Helper()
	var label string
	var value int
	if err := c.QueryRowContext(context.Background(), "SHOW SESSION STATUS LIKE 'Com_delete'").Scan(&label, &value); err != nil {
		t.Fatal(err)
	}
	return value
}
