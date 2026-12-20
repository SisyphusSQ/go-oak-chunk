package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

type readDrainParent struct {
	context.Context
	read context.Context
}

func (p readDrainParent) ReadSelectContext() context.Context { return p.read }

func partitionDrainRunner(t *testing.T, window Window, limits Limits) (MySQLPartitionRunner, *sql.Conn) {
	t.Helper()
	script := newMySQL80PartitionScript(
		[][]driver.Value{{"p2025Q1", "RANGE", "TO_DAYS(created_at)", nil}},
		[][]driver.Value{{"app/events#p#p2025q1", int64(1001)}}, nil)
	query := script.query
	var owner driver.Value
	const stamp = "2025-01-01 00:00:00"
	script.query = func(q string, a []driver.NamedValue) (driver.Rows, error) {
		switch {
		case q == sessionOwnerSQL:
			return mysqlRows("owner", []driver.Value{owner}), nil
		case strings.HasPrefix(q, "SELECT GET_LOCK"):
			owner = int64(42)
			return mysqlRows("locked", []driver.Value{int64(1)}), nil
		case strings.HasSuffix(q, "LIMIT 0 FOR UPDATE"):
			return mysqlRows("id"), nil
		case strings.HasSuffix(q, "FOR UPDATE"):
			return mysqlRows("id,ts", []driver.Value{int64(1), stamp}), nil
		case strings.HasPrefix(q, "SELECT `created_at`, `id`"):
			return mysqlRows("ts,id", []driver.Value{stamp, int64(1)}), nil
		}
		return query(q, a)
	}
	script.exec = func(string, []driver.NamedValue) (driver.Result, error) { return driver.RowsAffected(1), nil }
	conn := newScriptConn(t, script)
	ctx := context.Background()
	e := MySQLPartitionEngine{}
	plan, err := e.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := e.Acquire(ctx, conn, plan.Spec.Target, "partition-writer")
	if err != nil {
		t.Fatal(err)
	}
	req := MySQLPartitionRequest{Lag: LagAdmission{Mode: LagConfirmedEmpty, EvidenceRef: "proof", PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true},
		Binding: Binding{TaskID: "t", RunID: "r", UnitID: "u", ApprovedDigest: plan.Digest, Epoch: 1},
		Writer:  writer, Plan: plan, Window: window, Remaining: limits, NextNumber: 1}
	r, err := e.NewRun(ctx, conn, req, MySQLHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(context.Context, Receipt) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	return r, conn
}

var drainEngines = []string{"mysql", "partition", "primary", "tidb", "ob", "ob_independent"}

func drainRunner(t *testing.T, engine, mode string) (interface{ Stop() }, *sql.Conn) {
	t.Helper()
	rows := int64(1)
	limits := Limits{Rows: &rows, BatchSize: 1, RowsPerSec: 10000, Statement: 2 * time.Second, Receipt: time.Second}
	now := time.Now().UTC()
	window := Window{Start: now.Add(-time.Minute), End: now.Add(time.Minute)}
	const boundary = 100 * time.Millisecond
	switch mode {
	case "duration":
		d := boundary
		limits.Duration = &d
	case "window":
		window.End = now.Add(boundary)
	}
	switch engine {
	case "mysql":
		f := newRunFixture(t, true)
		f.req.Remaining, f.req.Window = limits, window
		return f.create(), f.conn
	case "partition":
		return partitionDrainRunner(t, window, limits)
	case "primary":
		f := newPrimaryFixture(t)
		limits.BatchSize = 2
		*limits.Rows = 2
		f.req.Window, f.request.Window, f.request.Remaining = window, window, limits
		return f.runner(), f.conn
	case "tidb":
		f := newTiDBFixture(t)
		if err := f.setup(); err != nil {
			t.Fatal(err)
		}
		f.req.Window, f.req.Remaining = window, limits
		return f.runner(), f.conn
	case "ob", "ob_independent":
		var f *obFixture
		if engine == "ob" {
			f = obWriters(t, 1, true)
		} else {
			f = independentFixture(t, 2)
		}
		f.req.Window, f.req.Remaining = window, limits
		r, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		return r, f.conns[0]
	}
	panic(engine)
}

func runDraining(t *testing.T, runner interface{ Stop() }, ctx context.Context) (Result, error) {
	t.Helper()
	if !runner.(interface{ SupportsReadDrain() bool }).SupportsReadDrain() {
		t.Fatal("read drain unavailable")
	}
	switch r := runner.(type) {
	case Runner:
		return r.Run(ctx)
	case MySQLPartitionRunner:
		out, err := r.Run(ctx)
		return out.Result, err
	case OBRunner:
		out, err := r.Run(ctx)
		if out.Frozen || out.Effect == RolledBack && (len(out.Pending) != 1 || out.Dispositions[1].Effect != RolledBack) {
			t.Errorf("bad stop disposition: %+v err=%v", out, err)
		}
		return out.Result, err
	}
	panic("unknown runner")
}

func editDrainScript(t *testing.T, conn *sql.Conn, edit func(*mysqlScript)) {
	t.Helper()
	if err := conn.Raw(func(raw any) error { edit(raw.(*mysqlScript)); return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestDeleteDrainFences(t *testing.T) {
	for _, engine := range drainEngines {
		for _, mode := range []string{"window", "duration", "stop", "read_drain"} {
			t.Run(engine+"/"+mode, func(t *testing.T) {
				r, conn := drainRunner(t, engine, mode)
				read, stopReads := context.WithCancel(context.Background())
				defer stopReads()
				var deletes, rollbacks, routes int
				editDrainScript(t, conn, func(s *mysqlScript) {
					rollback := s.rollback
					s.rollback = func() error {
						rollbacks++
						if rollback != nil {
							return rollback()
						}
						return nil
					}
					s.observeSQL = func(ctx context.Context, q string) {
						if deletes != 0 && q == obRouteSQL {
							routes++
						}
						if !strings.HasPrefix(q, "DELETE ") {
							return
						}
						deletes++
						switch mode {
						case "stop":
							r.Stop()
						case "read_drain":
							stopReads()
						default:
							time.Sleep(200 * time.Millisecond)
						}
						if ctx.Err() != nil {
							t.Errorf("interrupted DELETE: %v", ctx.Err())
						}
					}
				})
				out, err := runDraining(t, r, readDrainParent{context.Background(), read})
				if deletes != 1 || strings.HasPrefix(engine, "ob") && routes != 1 {
					t.Fatalf("deletes=%d routes=%d out=%+v err=%v", deletes, routes, out, err)
				}
				if mode == "read_drain" {
					want := int64(1)
					if engine == "primary" {
						want = 2
					}
					if err != nil && err != context.Canceled || out.Effect != Committed || out.Ack != Durable || out.Batches != 1 || out.ConfirmedRows != want || rollbacks != 0 {
						t.Fatalf("lost admitted batch: %+v err=%v", out, err)
					}
					return
				}
				want := map[string]error{"window": ErrWindow, "duration": context.DeadlineExceeded, "stop": context.Canceled}[mode]
				if !errors.Is(err, want) || errors.Is(err, ErrRollback) || errors.Is(err, ErrCommitUnknown) || rollbacks != 1 || out.Effect != RolledBack || out.Ack == Unconfirmed || out.Batches != 0 || out.CommittedRows != 0 {
					t.Fatalf("rollbacks=%d out=%+v err=%v", rollbacks, out, err)
				}
			})
		}
	}
}

func TestCancelBeforeDelete(t *testing.T) {
	for _, engine := range append([]string{"primary_scan", "ob_init", "ob_route"}, drainEngines...) {
		t.Run(engine, func(t *testing.T) {
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			var conn *sql.Conn
			var run func() (Result, error)
			switch engine {
			case "ob_init", "ob_route":
				f := obWriters(t, 1, true)
				conn = f.conns[0]
				run = func() (Result, error) {
					var err error
					if engine == "ob_init" {
						_, _, err = f.engine.NewBoundRun(parent, f.conns, f.req, f.hooks)
					} else {
						_, err = ReadOBRoute(parent, conn)
					}
					return Result{Effect: NoWrite}, err
				}
			default:
				name := engine
				if name == "primary_scan" {
					name = "primary"
				}
				r, c := drainRunner(t, name, "")
				conn = c
				run = func() (Result, error) { return runDraining(t, r, parent) }
			}
			var txCtx context.Context
			var deletes, rollbacks int
			editDrainScript(t, conn, func(s *mysqlScript) {
				s.observeBegin = func(ctx context.Context) { txCtx = ctx }
				rollback := s.rollback
				s.rollback = func() error {
					rollbacks++
					if rollback != nil {
						return rollback()
					}
					return nil
				}
				s.observeSQL = func(ctx context.Context, q string) {
					if strings.HasPrefix(q, "DELETE ") {
						deletes++
					}
					if !(strings.HasSuffix(q, "FOR UPDATE") || engine == "primary_scan" && strings.HasSuffix(q, " LIMIT 0") || engine == "ob_init" && q == obTxStateSQL && txCtx != nil || engine == "ob_route" && q == obRouteSQL) {
						return
					}
					cancel()
					if ctx.Err() == nil || txCtx == nil || txCtx.Err() != nil {
						t.Error("pre-write cancellation leaked into BeginTx or failed to reach the statement")
					}
					if _, ok := txCtx.Deadline(); !ok {
						t.Error("unbounded transaction")
					}
				}
			})
			out, err := run()
			if parent.Err() == nil || err == nil || errors.Is(err, ErrRollback) || errors.Is(err, ErrCommitUnknown) || out.Effect != NoWrite || out.Ack == Unconfirmed || deletes != 0 || rollbacks != 1 || txCtx.Err() == nil {
				t.Fatalf("rollbacks=%d deletes=%d out=%+v err=%v", rollbacks, deletes, out, err)
			}
		})
	}
}

func TestCandidateReadDrain(t *testing.T) {
	for _, engine := range drainEngines {
		t.Run(engine, func(t *testing.T) {
			r, conn := drainRunner(t, engine, "")
			read, cancel := context.WithCancel(context.Background())
			defer cancel()
			prefix := map[string]string{
				"mysql":          "SELECT `id`, `ts`",
				"partition":      "SELECT `created_at`, `id`",
				"primary":        "SELECT `id`, CASE WHEN",
				"tidb":           "SELECT /*+ MAX_EXECUTION_TIME(",
				"ob":             "SELECT /*+ PARALLEL(1)",
				"ob_independent": "SELECT /*+ PARALLEL(1)",
			}[engine]
			var interrupted bool
			editDrainScript(t, conn, func(s *mysqlScript) {
				s.observeSQL = func(ctx context.Context, q string) {
					if !strings.HasPrefix(q, prefix) {
						return
					}
					cancel()
					select {
					case <-ctx.Done():
						interrupted = true
					case <-time.After(100 * time.Millisecond):
						t.Error("drain failed to cancel candidate read")
					}
				}
			})
			out, err := runDraining(t, r, readDrainParent{context.Background(), read})
			if !interrupted || err == nil || out.Effect != NoWrite || out.Batches != 0 || errors.Is(err, ErrRollback) || errors.Is(err, ErrCommitUnknown) {
				t.Fatalf("interrupted=%t out=%+v err=%v", interrupted, out, err)
			}
		})
	}
}

func TestHardCancelAndLostRollback(t *testing.T) {
	for _, engine := range drainEngines {
		t.Run(engine, func(t *testing.T) {
			r, conn := drainRunner(t, engine, "")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			editDrainScript(t, conn, func(s *mysqlScript) {
				s.observeSQL = func(op context.Context, q string) {
					if strings.HasPrefix(q, "DELETE ") {
						cancel()
						if op.Err() != context.Canceled {
							t.Error("hard cancellation did not reach DELETE")
						}
					}
				}
				s.exec = func(string, []driver.NamedValue) (driver.Result, error) { return nil, context.Canceled }
				s.rollback = func() error { return driver.ErrBadConn }
			})
			var out Result
			var err error
			if ob, ok := r.(OBRunner); ok {
				result, runErr := ob.Run(ctx)
				if !result.Frozen || len(result.Pending) != 1 {
					t.Fatalf("missing unknown disposition: %+v", result)
				}
				out, err = result.Result, runErr
			} else {
				out, err = runDraining(t, r, ctx)
			}
			if ctx.Err() == nil || !errors.Is(err, ErrRollback) || !errors.Is(err, ErrCommitUnknown) || out.Effect != Unknown || out.Batches != 0 {
				t.Fatalf("hard stop: %+v err=%v", out, err)
			}
		})
	}
}

func TestOBIndependentReadDrainWithAdmittedPeer(t *testing.T) {
	f := independentFixture(t, 2)
	r, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	read, cancel := context.WithCancel(context.Background())
	defer cancel()
	reading, interrupted := make(chan struct{}), make(chan struct{})
	configureOBDrivers(t, f, func(id uint64, s *mysqlScript) {
		s.observeSQL = func(op context.Context, q string) {
			switch {
			case id == 1 && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)"):
				close(reading)
				awaitOBPeer(t, op.Done(), "read drain")
				close(interrupted)
			case id == 2 && strings.HasPrefix(q, "DELETE "):
				awaitOBPeer(t, reading, "candidate")
				cancel()
				awaitOBPeer(t, interrupted, "interrupted candidate")
				if op.Err() != nil {
					t.Error("read drain canceled admitted peer")
				}
			}
		}
	})
	out, err := r.Run(readDrainParent{context.Background(), read})
	if !errors.Is(err, context.Canceled) || out.Frozen || len(out.Pending) != 0 || out.Ack != Durable || out.Effect != Committed || out.ConfirmedRows != 1 || len(f.calls) != 1 || len(f.receipts) != 1 || f.writes.Load() != 1 {
		t.Fatalf("result=%+v err=%v calls=%v receipts=%d", out, err, f.calls, len(f.receipts))
	}
}

// The controller may signal a read drain just before the run deadline.
// Keep the query in the driver until the common deadline passes so that
// the read child's cancellation wins the race deterministically.
func TestReadDrainAtDeadline(t *testing.T) {
	for _, engine := range drainEngines {
		t.Run(engine, func(t *testing.T) {
			r, conn := drainRunner(t, engine, "")
			end := time.Now().Add(80 * time.Millisecond)
			read, drain := context.WithDeadline(context.Background(), end)
			defer drain()
			var interrupted bool
			editDrainScript(t, conn, func(s *mysqlScript) {
				// A canceled query returns no rows. Returning usable data here
				// would race database/sql's asynchronous Rows.Close.
				query := s.query
				s.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
					if interrupted {
						return nil, context.Canceled
					}
					return query(q, args)
				}
				s.observeSQL = func(op context.Context, q string) {
					if !strings.HasPrefix(q, "SELECT ") {
						return
					}
					drain()
					awaitOBPeer(t, op.Done(), "candidate cancellation")
					interrupted = op.Err() == context.Canceled
					time.Sleep(time.Until(end) + time.Millisecond)
				}
			})
			out, err := runDraining(t, r, readDrainParent{context.Background(), read})
			if !interrupted || out.Reason != oak.ControlledTimeout || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || out.Effect != NoWrite || out.Ack != NotDue || out.Batches != 0 {
				t.Fatalf("interrupted=%t reason=%s phase=%s err=%v", interrupted, out.Reason, out.Phase, err)
			}
		})
	}
}

func TestOBIndependentRejectBeforeRegistration(t *testing.T) {
	for _, fault := range []string{"clean", "rollback"} {
		t.Run(fault, func(t *testing.T) {
			f := independentFixture(t, 2)
			rows := int64(1)
			f.req.Remaining.Rows = &rows
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f.fault = fault
			f.hooks.BeforeBatch = func(context.Context, Batch) error {
				cancel()
				return nil
			}
			entered := false
			f.hooks.BeforeStatementWave = func(context.Context, []Batch) ([]StatementPermit, error) {
				entered = true
				return nil, context.Canceled
			}
			r, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			out, err := r.Run(ctx)
			d := out.Dispositions[1]
			lost := fault == "rollback"
			if entered || !errors.Is(err, context.Canceled) || errors.Is(err, ErrRollback) != lost || out.Frozen != lost || f.writes.Load() != 0 || len(out.Pending) != 1 || !d.BeforeGuard || d.Phase != "prepare" || d.Effect != NoWrite || d.Ack != NotDue {
				t.Fatalf("entered=%t frozen=%t disposition=%+v err=%v", entered, out.Frozen, d, err)
			}
		})
	}
}

// Force the read cancellation to win immediately after checkTime(ctx), then
// let the run deadline elapse before the coordinator returns from the drain.
type readDrainAtFence struct {
	context.Context
	drain    context.CancelFunc
	deadline <-chan struct{}
}

func (r readDrainAtFence) Err() error {
	r.drain()
	<-r.deadline
	return r.Context.Err()
}

func TestOBIndependentDeadlineAfterReadCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	read, drain := context.WithCancel(ctx)
	defer drain()
	r := &obRun{}
	r.control.req.Window.Unlimited = true
	err := r.runIndependent(ctx, readDrainAtFence{read, drain, ctx.Done()}, &OBResult{})
	if err != context.DeadlineExceeded {
		t.Fatalf("late deadline returned %v", err)
	}
}

func TestReadDrainFencePreservesDiagnostics(t *testing.T) {
	for _, fence := range []error{ErrWindow, context.DeadlineExceeded} {
		read, cancel := context.WithCancel(context.Background())
		cancel()
		queryErr := sessionError(read, ErrCandidate)
		got := readStopError(queryErr, fence)
		if !errors.Is(got, ErrCandidate) || !errors.Is(got, fence) || errors.Is(got, context.Canceled) {
			t.Fatalf("read fence %v lost query diagnostic: %v", fence, got)
		}
		lost := errors.Join(queryErr, ErrRollback)
		if got := readStopError(lost, fence); got != lost {
			t.Fatalf("read fence %v hid rollback error: %v", fence, got)
		}
	}
}
