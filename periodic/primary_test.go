package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

type primaryFixture struct {
	*runFixture
	request   PrimaryRequest
	callbacks PrimaryHooks
	saved     PrimaryCursor
	phases    []string
	writing   bool
	highReads int
}

func (f *primaryFixture) primaryQuery(q string, a []driver.NamedValue) (driver.Rows, error) {
	switch {
	case strings.HasSuffix(q, " LIMIT 0"):
		return mysqlRows("id"), nil
	case strings.HasSuffix(q, " ORDER BY `id` DESC LIMIT 1"):
		f.highReads++
		return mysqlRows("id", []driver.Value{int64(4)}), nil
	case strings.HasSuffix(q, " ORDER BY `id` LIMIT 1"):
		low := int64(1)
		if len(a) == 2 {
			low = a[1].Value.(int64) + 1
		}
		if low > 4 {
			return mysqlRows("id"), nil
		}
		return mysqlRows("id", []driver.Value{low}), nil
	case strings.Contains(q, "COUNT(*) FROM (SELECT 1"):
		if !strings.Contains(q, "FORCE INDEX (`PRIMARY`)") || !strings.Contains(q, primaryBetween) {
			f.t.Fatal("unbounded count")
		}
		return mysqlRows("n", []driver.Value{min(int64(2), a[len(a)-1].Value.(int64))}), nil
	case strings.HasPrefix(q, "SELECT `id`, CASE WHEN"):
		if !f.inTx || !strings.Contains(q, "\x60ts\x60 < ? AND \x60tenant\x60 = ?") || a[0].Value != "2026-01-01 00:00:00" || a[1].Value != int64(7) {
			f.t.Fatal("missing pinned predicate")
		}
		var data [][]driver.Value
		lo, hi, n := a[2].Value.(int64), a[3].Value.(int64), a[4].Value.(int64)
		for k := lo; k <= hi && int64(len(data)) < n; k++ {
			var ts driver.Value
			if k > 2 {
				ts = "2025-01-01 00:00:00.000001"
			}
			if f.fault == "outside" {
				return mysqlRows("id,ts", []driver.Value{int64(20), ts}), nil
			}
			data = append(data, []driver.Value{k, ts})
		}
		return mysqlRows("id,ts", data...), nil
	case q == planIndexesQuery:
		return mysqlRows("index,seq,col,kind,sub,dir,visible", []driver.Value{"PRIMARY", int64(1), "id", "BTREE", nil, "A", "YES"}), nil
	}
	return f.query(q, a)
}

func newPrimaryFixture(t *testing.T) *primaryFixture {
	t.Helper()
	f := &primaryFixture{runFixture: newRunFixture(t, true)}
	f.conn = newScriptConn(t, &mysqlScript{query: f.primaryQuery,
		begin: func() error { f.inTx = true; f.writing = false; return nil },
		exec:  func(q string, a []driver.NamedValue) (driver.Result, error) { f.writing = true; return f.exec(q, a) },
		commit: func() error {
			f.inTx = false
			if f.writing && f.fault == "commit" {
				return errors.New("lost commit")
			}
			return nil
		},
		rollback: func() error {
			f.inTx = false
			if f.writing && f.fault == "rollback" {
				return errors.New("lost rollback")
			}
			return nil
		},
	})
	spec := f.req.Plan.Spec
	spec.Strategy = MySQLPrimary
	ctx := context.Background()
	if _, err := (MySQLEngine{}).Plan(ctx, f.conn, spec, CountRequest{Cap: 1, Timeout: time.Second}); !errors.Is(err, ErrPlan) {
		t.Fatal("time engine accepted primary")
	}
	p, err := (PrimaryEngine{}).Plan(ctx, f.conn, spec, CountRequest{Cap: 1, Timeout: time.Second})
	if err != nil || p.Count.State != "at_least" || p.Count.Rows != 2 || p.Index != "PRIMARY" {
		t.Fatalf("plan=%+v err=%v", p, err)
	}
	f.req.Plan = p
	f.req.Binding.ApprovedDigest = p.Digest
	f.request = PrimaryRequest{MySQLRequest: f.req, Scan: PrimaryLimits{Span: 2, Rows: 4, Duration: 5 * time.Second}}
	f.callbacks = PrimaryHooks{MySQLHooks: f.hooks, Save: func(ctx context.Context, e PrimaryEvent) error {
		if f.inTx || ctx.Err() != nil {
			t.Fatal("checkpoint at unsafe boundary")
		}
		if e.Phase == f.fault {
			return errors.New("lost checkpoint")
		}
		if e.Phase == PrimaryAdvance && (e.Lower != "1" || e.Upper != "2" || e.SpanRows != 2 || e.VisibleRows != 2 || e.Cursor.Scanned != 2 || e.Cursor.After != "2" || e.Cursor.Number != 0) {
			t.Errorf("invalid empty segment %+v", e)
		}
		f.phases = append(f.phases, e.Phase)
		f.saved = e.Cursor
		return nil
	}}
	f.callbacks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) {
		e, ok := PrimaryProgress(ctx)
		if !ok || e.Phase != PrimaryIntent || e.Batch != b.Number || !f.saved.Pending || e.Cursor != f.saved {
			t.Fatal("missing intent")
		}
		return f.hooks.BeforeStatement(ctx, b)
	}
	f.callbacks.AfterCommit = func(ctx context.Context, r Receipt) error {
		e, ok := PrimaryProgress(ctx)
		if !ok || e.Phase != PrimaryReceipt || !f.saved.Pending || e.Cursor.Pending || e.Cursor.Confirmed != r.CommittedRows || e.Cursor.Number != r.Number {
			t.Fatal("missing checkpoint in receipt")
		}
		if err := f.hooks.AfterCommit(ctx, r); err != nil {
			return err
		}
		f.phases = append(f.phases, e.Phase)
		f.saved = e.Cursor
		return nil
	}
	f.highReads = 0
	return f
}

func (f *primaryFixture) runner() Runner {
	f.t.Helper()
	runner, err := (PrimaryEngine{}).NewRun(context.Background(), f.conn, f.request, f.callbacks)
	if err != nil {
		f.t.Fatal(err)
	}
	return runner
}

func TestPrimaryScanResume(t *testing.T) {
	f := newPrimaryFixture(t)
	f.request.Scan.Rows = 2
	result, err := f.runner().Run(context.Background())
	if err != nil || result.Reason != oak.ControlledBudgetReached || result.Phase != PrimaryYield || result.CommittedRows != 0 || f.deletes != 0 || f.saved.Elapsed <= 0 || !slices.Equal(f.phases, []string{PrimaryAdvance, PrimaryYield}) {
		t.Fatalf("%+v %v %v", result, err, f.phases)
	}
	f.request.Checkpoint = &f.saved
	f.request.Scan.Rows = 4
	result, err = f.runner().Run(context.Background())
	if err != nil || result.Reason != oak.ControlledExhausted || result.DurableCursor != nil || result.CommittedRows != 2 || f.saved.Scanned != 4 || !f.saved.Complete || f.highReads != 1 || !slices.Equal(f.ids, []int64{3, 4}) || !slices.Equal(f.phases, []string{PrimaryAdvance, PrimaryYield, PrimaryIntent, PrimaryReceipt}) {
		t.Fatalf("%+v %v %+v %v", result, err, f.saved, f.phases)
	}
}

func TestPrimaryFaults(t *testing.T) {
	for _, tc := range []struct {
		name    string
		deletes int
		effect  Effect
		pending bool
	}{
		{"shape", 0, NoWrite, false}, {"identity", 0, NoWrite, false}, {"owner", 0, NoWrite, false}, {"outside", 0, NoWrite, false},
		{PrimaryAdvance, 0, NoWrite, false}, {PrimaryIntent, 0, NoWrite, false},
		{"authorize", 0, NoWrite, false}, {"register", 0, NoWrite, false},
		{"partial", 1, RolledBack, false}, {"execute", 1, RolledBack, false},
		{"rollback", 1, Unknown, true}, {"commit", 1, Unknown, true}, {"receipt", 1, Committed, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPrimaryFixture(t)
			f.fault = tc.name
			run := f.runner()
			out, err := run.Run(context.Background())
			if err == nil || out.Effect != tc.effect || f.deletes != tc.deletes || f.saved.Pending != tc.pending || f.saved.Confirmed != 0 || f.saved.Complete {
				t.Fatalf("%+v %v saved=%+v writes=%d", out, err, f.saved, f.deletes)
			}
			if tc.pending {
				f.request.Checkpoint = &f.saved
				if _, err = (PrimaryEngine{}).NewRun(context.Background(), f.conn, f.request, f.callbacks); !errors.Is(err, ErrCursor) {
					t.Fatal("unresolved checkpoint accepted", err)
				}
			}
			if _, err = run.Run(context.Background()); !errors.Is(err, oak.ErrExecutorAlreadyRun) || f.deletes != tc.deletes {
				t.Fatal("unsafe restart")
			}
		})
	}
}

func TestPrimaryInvalidAndExpired(t *testing.T) {
	for _, name := range []string{"unapproved", "forged", "gate", "save", "expired", "bad_span", "elapsed", "wrong_run", "pending", "blocked", "complete", "out_of_range", "stale", "legacy", "stopped", "breaker", "soft"} {
		t.Run(name, func(t *testing.T) {
			f := newPrimaryFixture(t)
			req := &f.request
			c := PrimaryCursor{Version: req.Plan.Version, Digest: req.Plan.Digest, RunID: req.Binding.RunID, High: "4", After: "2", Scanned: 2}
			req.Checkpoint = &c
			switch name {
			case "unapproved":
				req.Binding.ApprovedDigest = ""
			case "forged":
				req.Plan.Spec.Filters[0].Values[0] = "42"
			case "gate":
				f.callbacks.LagGuard = nil
			case "save":
				f.callbacks.Save = nil
			case "expired":
				req.Window = Window{Start: time.Now().UTC().Add(-time.Hour), End: time.Now().UTC().Add(-time.Minute)}
			case "bad_span":
				req.Scan.Span = PrimaryMaxSpan + 1
			case "elapsed":
				c.Elapsed = req.Scan.Duration + time.Second
			case "wrong_run":
				c.RunID = "other"
			case "pending":
				c.Pending = true
			case "blocked":
				c.Blocked = true
			case "complete":
				c.Complete = true
			case "out_of_range":
				c.High = "9223372036854775808"
			case "stale":
				c.Number = 1
			case "legacy":
				req.Resume = &Cursor{}
			case "soft":
				req.YieldAt = time.Now().Add(-time.Second)
			case "breaker":
				req.EnforceTotalBudget = true
				*req.Remaining.Rows = 1
			}
			runner, err := (PrimaryEngine{}).NewRun(context.Background(), f.conn, *req, f.callbacks)
			if err == nil {
				if name == "stopped" {
					runner.Stop()
				}
				out, runErr := runner.Run(context.Background())
				switch name {
				case "soft":
					if runErr != nil || out.Phase != PrimaryYield {
						t.Fatal(out, runErr)
					}
				case "stopped":
					if out.Reason != oak.ControlledCanceled || runner.Wait(context.Background()) != nil {
						t.Fatal(out, runErr)
					}
				case "expired":
					if !errors.Is(runErr, ErrWindow) {
						t.Fatal(out, runErr)
					}
				case "breaker":
					if !errors.Is(runErr, ErrPrimaryMaxRows) {
						t.Fatal(out, runErr)
					}
				default:
					t.Fatal("accepted invalid input")
				}
			} else if name == "soft" || name == "stopped" || name == "expired" || name == "breaker" {
				t.Fatal(err)
			}
			if f.deletes != 0 {
				t.Fatal("unexpected DELETE")
			}
		})
	}
}

func TestPrimaryAfterLagSoftBoundary(t *testing.T) {
	f := newPrimaryFixture(t)
	// Move the runner's injected soft deadline during the wait instead of
	// depending on scheduler timing.
	var run *primaryRun
	f.callbacks.LagGuard = func(context.Context, oak.ControlledBatch) error {
		run.yieldAt = time.Now().Add(-time.Second)
		return nil
	}
	run = f.runner().(*primaryRun)
	out, err := run.Run(context.Background())
	if err != nil || out.Phase != PrimaryYield || f.saved.After != "2" || f.saved.Scanned != 4 || f.saved.Pending || f.deletes != 0 {
		t.Fatalf("%+v %v %+v", out, err, f.saved)
	}
}

func TestPrimaryRangeSignedAndUnsigned(t *testing.T) {
	for _, tc := range []struct {
		typ, low, high, upper string
		width                 int64
	}{
		{"bigint", "-9223372036854775808", "9223372036854775807", "-9223372036854675809", 100000},
		{"bigint", "-2", "2", "2", 5},
		{"bigint unsigned", "18446744073709551614", "18446744073709551615", "18446744073709551615", 2},
	} {
		p := Plan{PK: []Column{{Name: "id", SQLType: tc.typ}}}
		conn := newScriptConn(t, &mysqlScript{query: func(q string, args []driver.NamedValue) (driver.Rows, error) {
			return mysqlRows("id", []driver.Value{tc.low}), nil
		}})
		e, err := primaryRange(context.Background(), conn, p, PrimaryCursor{High: tc.high}, PrimaryMaxSpan)
		if err != nil || e.Upper != tc.upper || e.SpanRows != tc.width {
			t.Fatalf("range %+v err=%v", e, err)
		}
	}
}

func TestPrimaryReadAndWriteDeadlines(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		duration, elapsed, parent, want time.Duration
	}{
		{"independent", 2 * time.Minute, 0, 3 * time.Minute, time.Minute},
		{"resumed scan", time.Minute, 48 * time.Second, 3 * time.Minute, 12 * time.Second},
		{"earlier parent", 2 * time.Minute, 0, 9 * time.Second, 9 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPrimaryFixture(t)
			req := &f.request
			req.Scan.Duration = tc.duration
			req.Remaining.Duration = nil
			req.Remaining.Statement = 5 * time.Second
			req.Remaining.Receipt = 2 * time.Second
			req.EnforceTotalBudget = true
			if tc.elapsed > 0 {
				req.Checkpoint = &PrimaryCursor{Version: req.Plan.Version, Digest: req.Plan.Digest, RunID: req.Binding.RunID, High: "4", After: "2", Scanned: 2, Elapsed: tc.elapsed}
			}
			seen := map[string]bool{}
			check := func(ctx context.Context, stage string, want time.Duration) {
				t.Helper()
				seen[stage] = true
				end, ok := ctx.Deadline()
				if left := time.Until(end); !ok || left > want || left < want-time.Second {
					t.Errorf("%s deadline remaining %v, want %v", stage, left, want)
				}
			}
			if err := f.conn.Raw(func(raw any) error {
				raw.(*mysqlScript).observeSQL = func(ctx context.Context, q string) {
					switch {
					case strings.Contains(q, "COUNT(*) FROM (SELECT 1"):
						check(ctx, "precheck", tc.want)
					case strings.HasPrefix(q, "SELECT `id`, CASE WHEN"):
						check(ctx, "segment", tc.want)
					case strings.HasSuffix(q, "FOR UPDATE"):
						check(ctx, "lock", 5*time.Second)
					case strings.HasPrefix(q, "DELETE "):
						check(ctx, "delete", 5*time.Second)
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			before, after := f.callbacks.BeforeStatement, f.callbacks.AfterCommit
			f.callbacks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) {
				check(ctx, "write", 5*time.Second)
				return before(ctx, b)
			}
			f.callbacks.AfterCommit = func(ctx context.Context, rc Receipt) error {
				check(ctx, "receipt", 2*time.Second)
				return after(ctx, rc)
			}
			ctx, cancel := context.WithTimeout(context.Background(), tc.parent)
			defer cancel()
			out, err := f.runner().Run(ctx)
			if err != nil || out.ConfirmedRows != 2 || len(seen) != 6 {
				t.Fatalf("observed=%v result=%+v err=%v", seen, out, err)
			}
		})
	}
}
