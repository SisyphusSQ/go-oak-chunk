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
	cache, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	cache = filepath.Join(cache, ".cache")
	if err := os.MkdirAll(cache, 0700); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(cache, "goc-local-")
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
	if p.Spec.Target.TimeRule != "" {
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

func TestMySQLCompositeLocal(t *testing.T) {
	s := startLocal(t)
	ctx := context.Background()
	localExec(t, s.admin, "SET time_zone='+08:00'")
	spec := Spec{Target: s.target, Strategy: MySQLTime, TimeColumn: "consumed_at", CutoffUTC: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	spec.Target.TimeRule = BeijingUTCDatetime
	spec.Target.Table = "gateway_segment"
	localExec(t, s.admin, "CREATE TABLE gateway_segment(task_id VARCHAR(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, segment_index INT NOT NULL, consumed_at DATETIME(6), PRIMARY KEY(task_id,segment_index), KEY idx_ttl_consumed_at(consumed_at)) ENGINE=InnoDB")
	stamp := "2025-12-31 23:59:59.123456"
	localExec(t, s.admin, "INSERT INTO gateway_segment VALUES ('a',1,?),('a',2,?),('a',3,?),('b',1,?),('b',2,?),('c',1,?),('d',1,'2026-01-01'),('e',1,NULL)", stamp, stamp, stamp, stamp, stamp, stamp)
	for i := 0; i < 40; i++ {
		localExec(t, s.admin, "INSERT INTO gateway_segment VALUES ('retained',?,'2026-01-02')", i)
	}
	p := s.plan(t, spec, 10)
	if p.Count.State != "exact" || p.Count.Rows != 6 || p.Index != "idx_ttl_consumed_at" || len(p.PK) != 2 {
		t.Fatal("unexpected composite plan")
	}
	c, req := s.writer(t, p)
	var events localEvents
	req.Window = Window{Start: time.Now().UTC().Add(-time.Hour), End: time.Now().UTC().Add(-time.Minute)}
	if out, err := localRunner(t, c, req, events.hooks()).Run(ctx); !errors.Is(err, ErrWindow) || out.CommittedRows != 0 {
		t.Fatal("expired window", err)
	}
	req.Window = Window{Start: time.Now().UTC().Add(-time.Minute), End: time.Now().UTC().Add(time.Minute)}
	*req.Remaining.Rows = 2
	out, err := localRunner(t, c, req, events.hooks()).Run(ctx)
	if err != nil || out.ConfirmedRows != 2 || out.DurableCursor == nil || string(out.DurableCursor.Key[0]) != "a" || string(out.DurableCursor.Key[1]) != "2" {
		t.Fatal("first page", out.Phase, err)
	}
	req.Resume, req.NextNumber, req.Confirmed = out.DurableCursor, 2, 2
	*req.Remaining.Rows = 10
	hooks := events.hooks()
	before := hooks.BeforeBatch
	hooks.BeforeBatch = func(ctx context.Context, b Batch) error {
		if b.Number == 2 {
			localExec(t, s.admin, "DELETE FROM gateway_segment WHERE task_id='a' AND segment_index=3")
		}
		return before(ctx, b)
	}
	out, err = localRunner(t, c, req, hooks).Run(ctx)
	if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 5 || len(events.receipts) != 3 || events.receipts[1].AffectedRows != 1 || localInt(t, s.admin, "SELECT COUNT(*) FROM gateway_segment") != 42 || localInt(t, s.admin, "SELECT COUNT(*) FROM gateway_segment WHERE consumed_at < '2026-01-01'") != 0 {
		t.Fatal("resume", out.Phase, out.ConfirmedRows, err)
	}
	localExec(t, s.admin, "ALTER TABLE gateway_segment RENAME INDEX idx_ttl_consumed_at TO idx_changed")
	if _, err = (MySQLEngine{}).NewRun(ctx, c, req, hooks); !errors.Is(err, ErrPlan) {
		t.Fatal("DDL drift", err)
	}
	if err = (MySQLEngine{}).Release(ctx, c, req.Writer); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct{ name, ddl, index string }{
		{"fixed_prefix", "a INT,b INT,ts DATETIME(6) NOT NULL,PRIMARY KEY(a,b),KEY idx_a_ts(a,ts)", "idx_a_ts"},
		{"clock_pk", "a INT,b INT,ts DATETIME(6),PRIMARY KEY(ts,b)", "PRIMARY"},
		{"unix_pk", "a INT,b INT,ts BIGINT,PRIMARY KEY(a,b),KEY idx_ts(ts)", "idx_ts"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sp := spec
			sp.Target.Table, sp.TimeColumn = tc.name, "ts"
			localExec(t, s.admin, "CREATE TABLE "+tc.name+"("+tc.ddl+") ENGINE=InnoDB")
			if tc.name == "fixed_prefix" {
				sp.Filters = []Filter{{"a", "=", "integer", []string{"7"}}}
			}
			var value any = stamp
			if tc.name == "unix_pk" {
				sp.Target.TimeRule = UnixMilliseconds
				value = sp.unixCutoff() - 1
			}
			for i := 1; i <= 5; i++ {
				localExec(t, s.admin, "INSERT INTO "+tc.name+" VALUES(7,?,?)", i, value)
			}
			if tc.name == "fixed_prefix" {
				localExec(t, s.admin, "INSERT INTO fixed_prefix VALUES(8,1,?)", value)
			}
			var retained any = "2026-01-02"
			if tc.name == "unix_pk" {
				retained = sp.unixCutoff()
			}
			for i := 10; i < 50; i++ {
				localExec(t, s.admin, "INSERT INTO "+tc.name+" VALUES(9,?,?)", i, retained)
			}
			plan := s.plan(t, sp, 10)
			if plan.Index != tc.index || plan.Count.Rows != 5 {
				t.Fatal("wrong index/count")
			}
			writer, r := s.writer(t, plan)
			var ev localEvents
			result, err := localRunner(t, writer, r, ev.hooks()).Run(ctx)
			if err != nil || result.ConfirmedRows != 5 || result.Batches != 3 || localInt(t, s.admin, "SELECT COUNT(*) FROM "+tc.name+" WHERE a=7") != 0 {
				t.Fatal("delete", result.Phase, err)
			}
			if tc.name == "fixed_prefix" && localInt(t, s.admin, "SELECT COUNT(*) FROM fixed_prefix WHERE a=8") != 1 {
				t.Fatal("prefix scope")
			}
			if err = (MySQLEngine{}).Release(ctx, writer, r.Writer); err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, tc := range []struct {
		name, ddl     string
		primary, unix bool
	}{
		{"bad_suffix", "id INT,tenant_id INT,ts DATETIME,other_col INT,PRIMARY KEY(id,tenant_id),KEY bad(ts,other_col)", false, false},
		{"bad_primary", "id INT,tenant_id INT,ts DATETIME,PRIMARY KEY(id,tenant_id)", true, false},
		{"bad_unix", "ts BIGINT,id INT,PRIMARY KEY(ts,id)", false, true},
	} {
		sp := spec
		sp.Target.Table, sp.TimeColumn = tc.name, "ts"
		localExec(t, s.admin, "CREATE TABLE "+tc.name+"("+tc.ddl+") ENGINE=InnoDB")
		count := CountRequest{Cap: 10, Timeout: 3 * time.Second}
		if tc.unix {
			sp.Target.TimeRule = UnixSeconds
		}
		if tc.primary {
			sp.Strategy = MySQLPrimary
			_, err = (PrimaryEngine{}).Plan(ctx, s.admin, sp, count)
		} else {
			_, err = (MySQLEngine{}).Plan(ctx, s.admin, sp, count)
		}
		if !errors.Is(err, ErrStructure) {
			t.Fatal(tc.name, err)
		}
	}
}

func localPageExplain(t *testing.T, conn *sql.Conn, p Plan, after *Cursor) (string, string, string) {
	t.Helper()
	q, args, err := p.pageSelect(after, 2)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := conn.QueryContext(context.Background(), "EXPLAIN "+q, args...)
	if err != nil {
		t.Fatal(err)
	}
	cols, err := rows.Columns()
	if err != nil || !rows.Next() {
		t.Fatal("missing explain", err)
	}
	fields := make(map[string]*sql.NullString)
	dest := make([]any, len(cols))
	for i, name := range cols {
		fields[name] = new(sql.NullString)
		dest[i] = fields[name]
	}
	if err = rows.Scan(dest...); err != nil {
		t.Fatal(err)
	}
	if err = rows.Close(); err != nil {
		t.Fatal(err)
	}
	return fields["key"].String, fields["type"].String, fields["Extra"].String
}

func TestMySQLKeyEdgesLocal(t *testing.T) {
	s := startLocal(t)
	ctx := context.Background()
	base := Spec{Target: s.target, Strategy: MySQLTime, TimeColumn: "ts", CutoffUTC: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	for _, typ := range []string{"CHAR", "VARCHAR", "VARBINARY"} {
		for _, multi := range []bool{false, true} {
			table, key := "empty_"+strings.ToLower(typ), "b"
			if multi {
				table += "_multi"
				key = "a,b"
			}
			t.Run(table, func(t *testing.T) {
				spec := base
				spec.Target.Table = table
				localExec(t, s.admin, "CREATE TABLE "+table+"(a INT,b "+typ+"(16),ts DATETIME NOT NULL,PRIMARY KEY("+key+"), KEY idx_ts(ts)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
				localExec(t, s.admin, "INSERT INTO "+table+" VALUES (1,'','2020-01-01'),(1,'b','2020-01-01'),(1,'z','2030-01-01')")
				p := s.plan(t, spec, 5)
				c, req := s.writer(t, p)
				var events localEvents
				*req.Remaining.Rows = 1
				out, err := localRunner(t, c, req, events.hooks()).Run(ctx)
				if err != nil || out.ConfirmedRows != 1 || out.DurableCursor == nil {
					t.Fatal("first empty key", err)
				}
				k := out.DurableCursor.Key[len(p.PK)-1]
				if k == nil || len(k) != 0 {
					t.Fatal("empty key not preserved")
				}
				req.Resume, req.NextNumber, req.Confirmed = out.DurableCursor, 2, 1
				// On tiny tables 5.7 can prefer a full index scan on resume.
				// Do not relax EXPLAIN even when the watermark is empty.
				if _, access, _ := localPageExplain(t, s.admin, p, req.Resume); access == "index" {
					if _, err := readPage(ctx, s.admin, p, req.Resume, 2); !errors.Is(err, ErrStructure) {
						t.Fatal("full index scan admitted")
					}
				}
				for i := 0; i < 40; i++ {
					localExec(t, s.admin, "INSERT INTO "+table+" VALUES(2,?,'2030-01-01')", fmt.Sprint("keep", i))
				}
				localExec(t, s.admin, "ANALYZE TABLE "+table)
				*req.Remaining.Rows = 4
				out, err = localRunner(t, c, req, events.hooks()).Run(ctx)
				if err != nil || out.ConfirmedRows != 2 || len(events.receipts) != 2 || localInt(t, s.admin, "SELECT COUNT(*) FROM "+table+" WHERE ts < '2026-01-01'") != 0 || localInt(t, s.admin, "SELECT COUNT(*) FROM "+table) != 41 {
					t.Fatal("empty key resume", err, out.Phase, out.ConfirmedRows)
				}
				if err = (MySQLEngine{}).Release(ctx, c, req.Writer); err != nil {
					t.Fatal(err)
				}
			})
		}
	}

	for _, tc := range []struct {
		name     string
		retained int
		extra    bool
	}{
		{"tiny", 0, false}, {"skew", 120, false}, {"tiny_extra", 0, true}, {"skew_extra", 120, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := "prefix_" + tc.name
			spec := base
			spec.Target.Table = table
			spec.Filters = []Filter{{"a", "=", "string", []string{"foo"}}}
			if tc.extra {
				spec.Filters = append(spec.Filters, Filter{"flag", "=", "integer", []string{"1"}})
			}
			localExec(t, s.admin, "CREATE TABLE "+table+"(a VARCHAR(12) COLLATE utf8mb4_general_ci,b INT,ts DATETIME NOT NULL,flag INT, PRIMARY KEY(a,b),KEY idx_a_ts(a,ts)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
			localExec(t, s.admin, "INSERT INTO "+table+" VALUES('FOO',1,'2020-01-01',1),('foo ',2,'2020-01-01',1),('Foo',3,'2020-01-01',1),('bar',1,'2020-01-01',1)")
			for i := 0; i < tc.retained; i++ {
				localExec(t, s.admin, "INSERT INTO "+table+" VALUES('foo',?,'2030-01-01',1)", 10+i)
			}
			localExec(t, s.admin, "ANALYZE TABLE "+table)
			p := s.plan(t, spec, 5)
			if p.Index != "idx_a_ts" || p.Count.Rows != 3 {
				t.Fatal("prefix plan")
			}
			var after *Cursor
			for page := 1; page <= 2; page++ {
				key, access, extra := localPageExplain(t, s.admin, p, after)
				t.Logf("page %d key=%s type=%s extra=%s", page, key, access, extra)
				got, err := readPage(ctx, s.admin, p, after, 2)
				// The selective cases must actually read both pages through
				// the time index. Only tiny tables may safely reject the plan.
				unsafeOrder := strings.Contains(extra, "filesort") || strings.Contains(extra, "temporary")
				if tc.retained > 0 && (key != p.Index || unsafeOrder) {
					t.Fatalf("page %d: expected ordered access via %s, got %s (%s)", page, p.Index, key, extra)
				}
				if tc.retained == 0 && (key == "PRIMARY" || unsafeOrder) {
					if !errors.Is(err, ErrStructure) || len(got) != 0 {
						t.Fatal("unsafe access accepted")
					}
					return
				}
				if err != nil || len(got) != 3-page || string(got[0].Key[1]) != fmt.Sprint(2*page-1) {
					t.Fatal("incorrect page", err)
				}
				after = &got[len(got)-1]
			}
		})
	}
}

func TestMySQLDateLocal(t *testing.T) {
	s := startLocal(t)
	ctx := context.Background()
	connectRule := func(t *testing.T, rule string) *sql.Conn {
		t.Helper()
		cfg := mysql.NewConfig()
		cfg.User, cfg.DBName = "root", s.target.Schema
		cfg.Net, cfg.Addr = "unix", s.socket
		cfg.ParseTime = true
		cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = time.Second, 8*time.Second, 5*time.Second
		if rule == "" {
			cfg.Params = map[string]string{"time_zone": "'+00:00'"}
		} else {
			cfg.Loc = beijingZone
			cfg.Params = map[string]string{"time_zone": "'+08:00'"}
		}
		connector, err := mysql.NewConnector(cfg)
		if err != nil {
			t.Fatal(err)
		}
		db := sql.OpenDB(connector)
		db.SetMaxIdleConns(0)
		t.Cleanup(func() { db.Close() })
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}

	// 1. MySQLTime single PK + BeijingCalendar cross-day boundary (16:30Z -> Beijing 2026-12-12 00:30).
	t.Run("time_single_beijing", func(t *testing.T) {
		localExec(t, s.admin, "CREATE TABLE date_single(id BIGINT PRIMARY KEY, biz_date DATE NULL, KEY idx_biz_date(biz_date)) ENGINE=InnoDB")
		localExec(t, s.admin, "INSERT INTO date_single VALUES (1,'2026-12-10'),(2,'2026-12-11'),(3,'2026-12-11'),(4,'2026-12-12'),(5,NULL)")
		for i := 0; i < 40; i++ {
			localExec(t, s.admin, "INSERT INTO date_single VALUES (?,'2026-12-20')", 100+i)
		}
		localExec(t, s.admin, "ANALYZE TABLE date_single")
		conn := connectRule(t, BeijingCalendar)
		target := s.target
		target.Table, target.TimeRule = "date_single", BeijingCalendar
		spec := Spec{
			Strategy:   MySQLTime,
			Target:     target,
			TimeColumn: "biz_date",
			CutoffUTC:  time.Date(2026, 12, 11, 16, 30, 0, 0, time.UTC),
		}
		p, err := (MySQLEngine{}).Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 3 * time.Second})
		if err != nil || p.Count.State != "exact" || p.Count.Rows != 3 {
			t.Fatalf("plan=%+v err=%v", p.Count, err)
		}
		sess, err := (MySQLEngine{}).Acquire(ctx, conn, p.Spec.Target, "lock_date_single")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = (MySQLEngine{}).Release(ctx, conn, sess) }()
		// Run 1 deletes 2 rows (budget=2), then resume deletes 1 remaining row.
		two := int64(2)
		dur := 30 * time.Second
		var last *Cursor
		hooks := MySQLHooks{
			BeforeBatch: func(context.Context, Batch) error { return nil },
			BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
				return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
			},
			AfterCommit: func(_ context.Context, r Receipt) error {
				cp := copyCursor(r.Batch.Next)
				last = &cp
				return nil
			},
		}
		req := MySQLRequest{
			Lag:        LagAdmission{Mode: LagConfirmedEmpty, PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true, EvidenceRef: "e1"},
			Binding:    Binding{TaskID: "t1", RunID: "r1", UnitID: "u1", ApprovedDigest: p.Digest, Epoch: 1},
			Plan:       p,
			Writer:     sess,
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 2, RowsPerSec: 100, Rows: &two, Duration: &dur, Statement: 3 * time.Second, Receipt: 2 * time.Second},
			NextNumber: 1,
		}
		runner, err := (MySQLEngine{}).NewRun(ctx, conn, req, hooks)
		if err != nil {
			t.Fatal(err)
		}
		res, err := runner.Run(ctx)
		if err != nil || res.Reason != oak.ControlledBudgetReached || res.ConfirmedRows != 2 || last == nil || !last.TimeUTC.Equal(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)) {
			t.Fatalf("run1 res=%+v last=%+v err=%v", res, last, err)
		}
		rem := int64(10)
		req.Remaining.Rows = &rem
		req.Resume, req.NextNumber, req.Confirmed = last, last.Number+1, last.Confirmed
		req.Binding.Epoch = 2
		runner2, err := (MySQLEngine{}).NewRun(ctx, conn, req, hooks)
		if err != nil {
			t.Fatal(err)
		}
		res2, err := runner2.Run(ctx)
		if err != nil || res2.Reason != oak.ControlledExhausted || res2.ConfirmedRows != 3 {
			t.Fatalf("run2 res=%+v err=%v", res2, err)
		}
		var remain int
		if err := s.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM date_single WHERE id IN (1,2,3)").Scan(&remain); err != nil || remain != 0 {
			t.Fatalf("expired remain=%d err=%v", remain, err)
		}
		if err := s.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM date_single WHERE id IN (4,5)").Scan(&remain); err != nil || remain != 2 {
			t.Fatalf("retained boundary/null=%d err=%v", remain, err)
		}
	})

	// 2. MySQLTime composite PK containing DATE (UTC rule).
	t.Run("time_composite_pk_utc", func(t *testing.T) {
		localExec(t, s.admin, "CREATE TABLE date_cpk(biz_date DATE NOT NULL, seq INT NOT NULL, PRIMARY KEY(biz_date, seq)) ENGINE=InnoDB")
		localExec(t, s.admin, "INSERT INTO date_cpk VALUES ('2026-12-09',1),('2026-12-10',1),('2026-12-10',2),('2026-12-11',1)")
		for i := 0; i < 40; i++ {
			localExec(t, s.admin, "INSERT INTO date_cpk VALUES ('2026-12-20',?)", i+1)
		}
		localExec(t, s.admin, "ANALYZE TABLE date_cpk")
		conn := connectRule(t, "")
		target := s.target
		target.Table, target.TimeRule = "date_cpk", ""
		spec := Spec{
			Strategy:   MySQLTime,
			Target:     target,
			TimeColumn: "biz_date",
			CutoffUTC:  time.Date(2026, 12, 11, 0, 30, 0, 0, time.UTC),
		}
		p, err := (MySQLEngine{}).Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 3 * time.Second})
		if err != nil || p.Count.State != "exact" || p.Count.Rows != 3 {
			t.Fatalf("cpk plan=%+v err=%v", p.Count, err)
		}
		sess, err := (MySQLEngine{}).Acquire(ctx, conn, p.Spec.Target, "lock_date_cpk")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = (MySQLEngine{}).Release(ctx, conn, sess) }()
		ten := int64(10)
		dur := 30 * time.Second
		hooks := MySQLHooks{
			BeforeBatch: func(context.Context, Batch) error { return nil },
			BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
				return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
			},
			AfterCommit: func(context.Context, Receipt) error { return nil },
		}
		runner, err := (MySQLEngine{}).NewRun(ctx, conn, MySQLRequest{
			Lag:        LagAdmission{Mode: LagConfirmedEmpty, PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true, EvidenceRef: "e2"},
			Binding:    Binding{TaskID: "t2", RunID: "r2", UnitID: "u2", ApprovedDigest: p.Digest, Epoch: 1},
			Plan:       p,
			Writer:     sess,
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 2, RowsPerSec: 100, Rows: &ten, Duration: &dur, Statement: 3 * time.Second, Receipt: 2 * time.Second},
			NextNumber: 1,
		}, hooks)
		if err != nil {
			t.Fatal(err)
		}
		res, err := runner.Run(ctx)
		if err != nil || res.Reason != oak.ControlledExhausted || res.ConfirmedRows != 3 {
			t.Fatalf("cpk res=%+v err=%v", res, err)
		}
		var remain int
		if err := s.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM date_cpk WHERE biz_date = '2026-12-11'").Scan(&remain); err != nil || remain != 1 {
			t.Fatalf("boundary retained=%d err=%v", remain, err)
		}
	})

	// 3. MySQLPrimary scanning DATE column without secondary index.
	t.Run("primary_date_beijing", func(t *testing.T) {
		localExec(t, s.admin, "CREATE TABLE date_primary(id BIGINT PRIMARY KEY, biz_date DATE NULL) ENGINE=InnoDB")
		localExec(t, s.admin, "INSERT INTO date_primary VALUES (1,'2026-12-10'),(2,'2026-12-11'),(3,'2026-12-12'),(4,NULL)")
		conn := connectRule(t, BeijingCalendar)
		target := s.target
		target.Table, target.TimeRule = "date_primary", BeijingCalendar
		spec := Spec{
			Strategy:   MySQLPrimary,
			Target:     target,
			TimeColumn: "biz_date",
			CutoffUTC:  time.Date(2026, 12, 11, 16, 30, 0, 0, time.UTC),
		}
		p, err := (PrimaryEngine{}).Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 3 * time.Second})
		if err != nil || p.Count.State != "exact" || p.Count.Rows != 2 {
			t.Fatalf("primary plan=%+v err=%v", p.Count, err)
		}
		sess, err := (PrimaryEngine{}).Acquire(ctx, conn, p.Spec.Target, "lock_date_primary")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = (PrimaryEngine{}).Release(ctx, conn, sess) }()
		ten := int64(10)
		dur := 30 * time.Second
		runner, err := (PrimaryEngine{}).NewRun(ctx, conn, PrimaryRequest{
			MySQLRequest: MySQLRequest{
				Lag:        LagAdmission{Mode: LagConfirmedEmpty, PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true, EvidenceRef: "e3"},
				Binding:    Binding{TaskID: "t3", RunID: "r3", UnitID: "u3", ApprovedDigest: p.Digest, Epoch: 1},
				Plan:       p,
				Writer:     sess,
				Window:     Window{Unlimited: true},
				Remaining:  Limits{BatchSize: 2, RowsPerSec: 100, Rows: &ten, Duration: &dur, Statement: 3 * time.Second, Receipt: 2 * time.Second},
				NextNumber: 1,
			},
			Scan: PrimaryLimits{Span: 100, Rows: 100, Duration: 30 * time.Second},
		}, PrimaryHooks{
			MySQLHooks: MySQLHooks{
				BeforeBatch: func(context.Context, Batch) error { return nil },
				BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
					return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
				},
				AfterCommit: func(context.Context, Receipt) error { return nil },
			},
			Save: func(context.Context, PrimaryEvent) error { return nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		res, err := runner.Run(ctx)
		if err != nil || res.Reason != oak.ControlledExhausted || res.ConfirmedRows != 2 {
			t.Fatalf("primary res=%+v err=%v", res, err)
		}
		var remain int
		if err := s.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM date_primary").Scan(&remain); err != nil || remain != 2 {
			t.Fatalf("primary remain=%d err=%v", remain, err)
		}
	})
}
