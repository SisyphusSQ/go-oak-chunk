package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	"github.com/SisyphusSQ/go-oak-chunk/v3/replication"
)

// Drive the exported path from Plan and Acquire through real database/sql
// transactions. The fake returns one timestamp for every key, including
// keys split across a checkpoint.
type runFixture struct {
	t        *testing.T
	conn     *sql.Conn
	engine   MySQLEngine
	req      MySQLRequest
	hooks    MySQLHooks
	events   []string
	pages    []int
	ids      []int64
	deletes  int
	receipts []Receipt
	fault    string
	lock     driver.Value
	inTx     bool
	onCommit func()
}

func (f *runFixture) query(q string, args []driver.NamedValue) (driver.Rows, error) {
	row := func(v ...driver.Value) (driver.Rows, error) {
		return mysqlRows(strings.Repeat("x,", len(v)-1)+"x", v), nil
	}
	switch {
	case q == sessionIdentitySQL:
		return row("server", "user@host", "app", int64(42), "+00:00", "8.0.36", int64(1))
	case strings.HasPrefix(q, "SELECT TABLE_ID"):
		if f.inTx && f.fault == "identity" {
			return row(int64(78))
		}
		return row(int64(77))
	case q == sessionOwnerSQL:
		if f.inTx && f.fault == "owner" {
			return row(int64(9))
		}
		return row(f.lock)
	case strings.HasPrefix(q, "SELECT GET_LOCK"):
		f.lock = int64(42)
		return row(int64(1))
	case strings.HasPrefix(q, "SELECT RELEASE_LOCK"):
		f.lock = nil
		return row(int64(1))
	case strings.HasPrefix(q, "SELECT VERSION()"):
		return row("8.0.36", "user@host", int64(1))
	case q == "SELECT @@global.partial_revokes":
		return row(int64(0))
	case q == planSafetyQuery:
		if f.inTx {
			f.events = append(f.events, "recheck")
		}
		return row(int64(1), int64(1), int64(0), int64(0))
	case strings.HasPrefix(q, planColumnsQuery):
		key := "bigint"
		if f.inTx && f.fault == "shape" {
			key = "bigint unsigned"
		}
		return mysqlRows("type,engine,name,kind,collation,max,precision,nullable,extra",
			[]driver.Value{"BASE TABLE", "InnoDB", "id", key, "", int64(0), nil, "NO", ""},
			[]driver.Value{"BASE TABLE", "InnoDB", "ts", "datetime(6)", "", int64(0), int64(6), "NO", ""},
			[]driver.Value{"BASE TABLE", "InnoDB", "tenant", "int", "", int64(0), nil, "NO", ""}), nil
	case q == planIndexesQuery:
		return mysqlRows("name,seq,col,type,sub,dir,visible",
			[]driver.Value{"PRIMARY", int64(1), "id", "BTREE", nil, "A", "YES"},
			[]driver.Value{"idx_ts", int64(1), "tenant", "BTREE", nil, "A", "YES"},
			[]driver.Value{"idx_ts", int64(2), "ts", "BTREE", nil, "A", "YES"}), nil
	case strings.HasPrefix(q, "EXPLAIN "):
		return mysqlRows("type,key,Extra", []driver.Value{"range", "idx_ts", "Using where"}), nil
	case strings.Contains(q, "COUNT(*) FROM (SELECT 1"):
		if args[len(args)-1].Value != int64(4) {
			f.t.Errorf("count cap %+v", args)
		}
		return row(int64(4))
	case strings.Contains(q, "LIMIT 0 FOR UPDATE"):
		f.events = append(f.events, "pin")
		return mysqlRows("id"), nil
	case strings.HasSuffix(q, "FOR UPDATE"):
		f.events = append(f.events, "lock")
		var data [][]driver.Value
		for _, a := range args[:len(args)-1] {
			data = append(data, []driver.Value{a.Value})
		}
		return mysqlRows("id", data...), nil
	case strings.HasPrefix(q, "SELECT `id`, `ts`"):
		f.events = append(f.events, "read")
		after := int64(0)
		if len(args) > 3 {
			if args[2].Value != "2025-12-31 23:59:59.123456" || args[3].Value != args[2].Value {
				f.t.Errorf("lost precision %+v", args)
			}
			after = args[4].Value.(int64)
		}
		n := int(args[len(args)-1].Value.(int64))
		f.pages = append(f.pages, n)
		var data [][]driver.Value
		for id := after + 1; id <= 5 && len(data) < n; id++ {
			data = append(data, []driver.Value{id, []byte("2025-12-31 23:59:59.123456")})
		}
		return mysqlRows("id,ts", data...), nil
	default:
		f.t.Errorf("unexpected query %s", q)
		return nil, ErrPlan
	}
}

func (f *runFixture) exec(q string, args []driver.NamedValue) (driver.Result, error) {
	f.events = append(f.events, "delete")
	f.deletes++
	if !f.inTx || !strings.Contains(q, "WHERE `ts` < ? AND `tenant` = ? AND `id` IN (") ||
		args[0].Value != "2026-01-01 00:00:00" || args[1].Value != int64(7) ||
		strings.Contains(q, "UTC_TIMESTAMP(6)") == f.req.Window.Unlimited {
		f.t.Errorf("unsafe query %s %+v", q, args)
	}
	n := args[len(args)-1].Value.(int64)
	for _, key := range args[2 : 2+n] {
		f.ids = append(f.ids, key.Value.(int64))
	}
	switch f.fault {
	case "execute", "rollback":
		return nil, errors.New("private driver message")
	case "partial":
		return driver.RowsAffected(n - 1), nil
	case "zero":
		return driver.RowsAffected(0), nil
	}
	return driver.RowsAffected(n), nil
}

func newRunFixture(t *testing.T, strict bool) *runFixture {
	t.Helper()
	ctx := context.Background()
	f := &runFixture{t: t}
	f.conn = newScriptConn(t, &mysqlScript{query: f.query, exec: f.exec,
		begin: func() error { f.inTx = true; f.events = append(f.events, "begin"); return nil },
		commit: func() error {
			f.inTx = false
			f.events = append(f.events, "commit")
			if f.onCommit != nil {
				f.onCommit()
			}
			if f.fault == "commit" {
				return errors.New("lost response")
			}
			return nil
		},
		rollback: func() error {
			f.inTx = false
			f.events = append(f.events, "rollback")
			if f.fault == "rollback" {
				return errors.New("lost response")
			}
			return nil
		},
	})
	p, err := f.engine.Plan(ctx, f.conn, Spec{Target: Target{Resource: "res", ServerUUID: "server", Schema: "app", Table: "events"}, TimeColumn: "ts", Strategy: MySQLTime, CutoffUTC: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Filters: []Filter{{Field: "tenant", Op: "=", ValueType: "integer", Values: []string{"7"}}}, RequireFullBatch: strict}, CountRequest{Cap: 3, Timeout: time.Second})
	if err != nil || p.Count.State != "at_least" || p.Count.Rows != 4 || p.Index != "idx_ts" {
		t.Fatalf("plan=%+v err=%v", p, err)
	}
	writer, err := f.engine.Acquire(ctx, f.conn, p.Spec.Target, "cleanup:app:events")
	if err != nil {
		t.Fatal(err)
	}
	rows := int64(3)
	duration := time.Minute
	f.req = MySQLRequest{
		Plan: p, Writer: writer, Binding: Binding{TaskID: "t", UnitID: "u", RunID: "r", Epoch: 1, ApprovedDigest: p.Digest},
		Lag:        LagAdmission{Mode: LagRequired, EvidenceRef: "sample", PolicyEnabled: true, InventoryVerified: true, ReplicaCount: 1},
		NextNumber: 1, Window: Window{Unlimited: true}, Remaining: Limits{BatchSize: 2, RowsPerSec: 10000, Rows: &rows, Duration: &duration, Statement: time.Second, Receipt: time.Second}}
	f.hooks = MySQLHooks{
		LagGuard: func(context.Context, oak.ControlledBatch) error { f.events = append(f.events, "lag"); return nil },
		BeforeBatch: func(_ context.Context, b Batch) error {
			f.events = append(f.events, "prepare")
			if f.inTx || b.CandidateDigest == "" {
				t.Error("prepare inside transaction or missing digest")
			}
			b.Next.Key[0][0] = '9'
			return nil
		},
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			f.events = append(f.events, "fence")
			if !f.inTx || b.Next.Key[0][0] == '9' {
				t.Error("invalid fence")
			}
			return StatementPermit{Batch: b.ControlledBatch, Registered: f.fault != "register", Authorized: f.fault != "authorize"}, nil
		},
		AfterCommit: func(ctx context.Context, receipt Receipt) error {
			f.events = append(f.events, "receipt")
			if f.inTx || ctx.Err() != nil || receipt.Batch.Next.Confirmed != receipt.CommittedRows || receipt.Number != receipt.Batch.Next.Number {
				t.Error("invalid receipt")
			}
			f.receipts = append(f.receipts, receipt)
			if f.fault == "receipt" {
				return errors.New("private receipt detail")
			}
			return nil
		},
	}
	return f
}

func (f *runFixture) create() Runner {
	f.t.Helper()
	run, err := f.engine.NewRun(context.Background(), f.conn, f.req, f.hooks)
	if err != nil {
		f.t.Fatal(err)
	}
	return run
}

func TestMySQLCheckpointAndWindow(t *testing.T) {
	f := newRunFixture(t, true)
	ctx := context.Background()
	run := f.create()
	*f.req.Remaining.Rows = 0
	f.req.Plan.Spec.Filters[0].Values[0] = "9"
	r, err := run.Run(ctx)
	if err != nil || r.Reason != oak.ControlledBudgetReached || r.DurableCursor == nil || r.ConfirmedRows != 3 || r.Batches != 2 || !slices.Equal(f.pages, []int{2, 1}) {
		t.Fatalf("%+v %v pages=%v", r, err, f.pages)
	}
	one := []string{"read", "lag", "prepare", "begin", "pin", "recheck", "lock", "fence", "delete", "commit", "receipt"}
	if !slices.Equal(f.events, slices.Concat(one, one)) {
		t.Fatal(f.events)
	}
	if err := run.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := run.Run(ctx); !errors.Is(err, oak.ErrExecutorAlreadyRun) {
		t.Fatal(err)
	}
	f.req.Plan.Spec.Filters[0].Values[0] = "7"
	f.req.Resume = r.DurableCursor
	f.req.NextNumber = 3
	f.req.Confirmed = 3
	f.req.Binding.Epoch++
	f.req.Window = Window{Start: time.Now().UTC().Add(-time.Minute), End: time.Now().UTC().Add(time.Minute)}
	f.req.Remaining.Rows = nil
	f.req.Remaining.Duration = nil
	f.req.Lag.Mode = LagConfirmedEmpty
	f.req.Lag.ReplicaCount = 0
	f.req.Lag.AllowEmpty = true
	f.hooks.LagGuard = nil
	f.events = nil
	resumed := f.create()
	r.DurableCursor.Key[0][0] = '8'
	r, err = resumed.Run(ctx)
	if err != nil || r.Reason != oak.ControlledExhausted || r.ConfirmedRows != 5 || r.Batches != 1 || r.DurableCursor.Number != 3 || slices.Contains(f.events, "lag") || !slices.Equal(f.ids, []int64{1, 2, 3, 4, 5}) {
		t.Fatalf("%+v err=%v ids=%v events=%v", r, err, f.ids, f.events)
	}
	if err := f.engine.Release(ctx, f.conn, f.req.Writer); err != nil {
		t.Fatal(err)
	}
	t.Logf("same-time ids=%v limits=%v confirmed=%d resumed number=%d", f.ids, f.pages, r.ConfirmedRows, r.DurableCursor.Number)
}

func TestMySQLFailures(t *testing.T) {
	for _, tc := range []struct {
		fault   string
		effect  Effect
		ack     Ack
		deletes int
		cause   error
	}{
		{"identity", NoWrite, NotDue, 0, ErrIdentity}, {"owner", NoWrite, NotDue, 0, ErrLock}, {"shape", NoWrite, NotDue, 0, ErrStructure},
		{"register", NoWrite, NotDue, 0, ErrBeforeStatement}, {"authorize", NoWrite, NotDue, 0, ErrBeforeStatement},
		{"execute", RolledBack, NotDue, 1, ErrWrite}, {"partial", RolledBack, NotDue, 1, ErrPartialBatch},
		{"rollback", Unknown, NotDue, 1, ErrCommitUnknown}, {"commit", Unknown, NotDue, 1, ErrCommitUnknown}, {"receipt", Committed, Unconfirmed, 1, ErrReceipt},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			f := newRunFixture(t, true)
			f.fault = tc.fault
			r, err := f.create().Run(context.Background())
			if !errors.Is(err, tc.cause) || strings.Contains(err.Error(), "private") || r.Effect != tc.effect || r.Ack != tc.ack || f.deletes != tc.deletes || r.DurableCursor != nil || r.ConfirmedRows != 0 {
				t.Fatalf("%+v err=%v events=%v", r, err, f.events)
			}
			if r.Effect == Committed && (r.CommittedRows != 2 || len(f.receipts) != 1 || r.LastReceipt == nil) {
				t.Fatal(r)
			}
			if r.Effect == Unknown && (r.Reason != oak.ControlledUnknown || len(f.receipts) != 0) {
				t.Fatal(r)
			}
			t.Logf("deletes=%d phase=%s effect=%s ack=%s committed=%d confirmed=%d", f.deletes, r.Phase, r.Effect, r.Ack, r.CommittedRows, r.ConfirmedRows)
		})
	}
}

func TestMySQLRejectInvalidRequest(t *testing.T) {
	for _, tc := range []struct {
		name   string
		want   error
		change func(*runFixture)
	}{
		{"lag", ErrLagGuard, func(f *runFixture) { f.hooks.LagGuard = nil }},
		{"permit", ErrBeforeStatement, func(f *runFixture) { f.hooks.BeforeStatement = nil }},
		{"policy", ErrPolicy, func(f *runFixture) { f.req.Lag.PolicyEnabled = false }},
		{"approval", ErrPlan, func(f *runFixture) { f.req.Binding.ApprovedDigest = "changed" }},
		{"table", ErrIdentity, func(f *runFixture) { f.req.Writer.Target.TableID = "other" }},
		{"index", ErrPlan, func(f *runFixture) { f.req.Plan.Index = "other" }},
		{"filter", ErrPlan, func(f *runFixture) { f.req.Plan.Spec.Filters[0].Values[0] = "8" }},
		{"batchPolicy", ErrPlan, func(f *runFixture) { f.req.Plan.Spec.RequireFullBatch = false }},
		{"count", ErrPlan, func(f *runFixture) { f.req.Plan.Count.State = "unavailable" }},
		{"window", ErrWindow, func(f *runFixture) { f.req.Window = Window{} }},
		{"budget", ErrBudget, func(f *runFixture) { *f.req.Remaining.Rows = -1 }},
		{"rate", ErrBudget, func(f *runFixture) { f.req.Remaining.RowsPerSec = 0 }},
		{"number", ErrCursor, func(f *runFixture) { f.req.NextNumber = 2 }},
		{"watermark", ErrCursor, func(f *runFixture) { f.req.Confirmed = 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRunFixture(t, true)
			tc.change(f)
			run, err := f.engine.NewRun(context.Background(), f.conn, f.req, f.hooks)
			if run != nil || !errors.Is(err, tc.want) || len(f.events) != 0 {
				t.Fatalf("run=%v err=%v events=%v", run, err, f.events)
			}
		})
	}
}

func TestMySQLCursorBinding(t *testing.T) {
	f := newRunFixture(t, false)
	r, err := f.create().Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	f.req.NextNumber, f.req.Confirmed = 3, 3
	for _, change := range []func(*Cursor){
		func(c *Cursor) { c.RunID = "other" }, func(c *Cursor) { c.Digest = "other" }, func(c *Cursor) { c.Partition = "unexpected" }, func(c *Cursor) { c.Version = "old" },
		func(c *Cursor) { c.Number-- }, func(c *Cursor) { c.Confirmed++ }, func(c *Cursor) { c.TimeUTC = f.req.Plan.Spec.CutoffUTC }, func(c *Cursor) { c.Key[0] = []byte("3.0") },
	} {
		c := copyCursor(*r.DurableCursor)
		change(&c)
		f.req.Resume = &c
		if _, err = f.engine.NewRun(context.Background(), f.conn, f.req, f.hooks); !errors.Is(err, ErrCursor) {
			t.Fatalf("cursor=%+v err=%v", c, err)
		}
	}
}

func TestMySQLZeroAndPartial(t *testing.T) {
	for _, fault := range []string{"zero", "partial"} {
		t.Run(fault, func(t *testing.T) {
			f := newRunFixture(t, false)
			f.fault = fault
			r, err := f.create().Run(context.Background())
			if err != nil || r.Reason != oak.ControlledExhausted || r.Batches != 3 || r.DurableCursor == nil || string(r.DurableCursor.Key[0]) != "5" || len(f.receipts) != 3 {
				t.Fatalf("%+v %v events=%v", r, err, f.events)
			}
			if fault == "zero" && r.ConfirmedRows != 0 || fault == "partial" && r.ConfirmedRows != 2 {
				t.Fatal(r)
			}
		})
	}
}

func TestMySQLStoppedBeforeWrite(t *testing.T) {
	for _, tc := range []string{"zero_rows", "zero_duration", "past", "future", "stop", "yield", "registration", "deadline", "panic"} {
		t.Run(tc, func(t *testing.T) {
			f := newRunFixture(t, true)
			now := time.Now().UTC()
			want := oak.ControlledGuardDenied
			switch tc {
			case "zero_rows":
				*f.req.Remaining.Rows = 0
				want = oak.ControlledBudgetReached
			case "zero_duration":
				*f.req.Remaining.Duration = 0
				want = oak.ControlledBudgetReached
			case "past":
				f.req.Window = Window{Start: now.Add(-2 * time.Minute), End: now.Add(-time.Minute)}
			case "future":
				f.req.Window = Window{Start: now.Add(time.Minute), End: now.Add(2 * time.Minute)}
			case "stop":
				want = oak.ControlledCanceled
			case "yield":
				f.hooks.LagGuard = func(context.Context, oak.ControlledBatch) error {
					return errors.Join(replication.ErrLagYield, errors.New("private"))
				}
			case "registration":
				f.hooks.BeforeStatement = func(_ context.Context, b Batch) (StatementPermit, error) {
					return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, errors.New("response lost")
				}
			case "deadline":
				want = oak.ControlledTimeout
				f.hooks.BeforeBatch = func(ctx context.Context, _ Batch) error { <-ctx.Done(); return nil }
				*f.req.Remaining.Duration = 10 * time.Millisecond
			case "panic":
				want = oak.ControlledFailed
				f.hooks.BeforeBatch = func(context.Context, Batch) error { panic("private") }
			}
			run := f.create()
			if tc == "stop" {
				run.Stop()
			}
			r, err := run.Run(context.Background())
			if r.Reason != want || f.deletes != 0 || r.Effect != NoWrite || r.DurableCursor != nil || r.ConfirmedRows != 0 || len(f.receipts) != 0 {
				t.Fatalf("%+v %v events=%v", r, err, f.events)
			}
			if (want == oak.ControlledBudgetReached) != (err == nil) || err != nil && strings.Contains(err.Error(), "private") {
				t.Fatal(err)
			}
			if tc == "yield" && !errors.Is(err, replication.ErrLagYield) {
				t.Fatal(err)
			}
		})
	}
}

func TestMySQLStopAtCommitAndReceiptFailure(t *testing.T) {
	for _, tc := range []string{"stop", "panic", "timeout"} {
		t.Run(tc, func(t *testing.T) {
			f := newRunFixture(t, true)
			switch tc {
			case "panic":
				f.hooks.AfterCommit = func(context.Context, Receipt) error { panic("private") }
			case "timeout":
				f.req.Remaining.Receipt = 5 * time.Millisecond
				f.hooks.AfterCommit = func(ctx context.Context, _ Receipt) error { <-ctx.Done(); return ctx.Err() }
			}
			run := f.create()
			f.onCommit = run.Stop
			r, err := run.Run(context.Background())
			if err == nil || r.Effect != Committed || r.CommittedRows != 2 || f.deletes != 1 || r.LastReceipt == nil {
				t.Fatalf("%+v err=%v", r, err)
			}
			if tc == "stop" {
				if !errors.Is(err, context.Canceled) || r.Ack != Durable || r.ConfirmedRows != 2 || r.DurableCursor == nil {
					t.Fatal(r)
				}
			} else if !errors.Is(err, ErrReceipt) || r.Ack != Unconfirmed || r.ConfirmedRows != 0 || r.DurableCursor != nil {
				t.Fatal(r)
			}
		})
	}
}

func TestMySQLStopAndWait(t *testing.T) {
	f := newRunFixture(t, true)
	entered, release := make(chan struct{}), make(chan struct{})
	f.hooks.LagGuard = func(ctx context.Context, _ oak.ControlledBatch) error { close(entered); <-release; return ctx.Err() }
	run := f.create()
	done := make(chan Result, 1)
	go func() { r, _ := run.Run(context.Background()); done <- r }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("gate did not start")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := run.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { run.Stop(); close(stopped) }()
	run.Stop()
	<-stopped
	close(release)
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := run.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if r := <-done; r.Reason != oak.ControlledCanceled || f.deletes != 0 {
		t.Fatal(r)
	}
}

func TestMySQLPacingAndTail(t *testing.T) {
	f := newRunFixture(t, true)
	f.req.Remaining.RowsPerSec = 20
	var starts []time.Time
	f.hooks.LagGuard = func(context.Context, oak.ControlledBatch) error { starts = append(starts, time.Now()); return nil }
	r, err := f.create().Run(context.Background())
	if err != nil || r.ConfirmedRows != 3 || len(starts) != 2 || starts[1].Sub(starts[0]) < 75*time.Millisecond {
		t.Fatalf("%v %v %+v", starts, err, r)
	}
	// A final one-row batch at 1 row/s must not wait past the deadline.
	f = newRunFixture(t, true)
	*f.req.Remaining.Rows = 1
	f.req.Remaining.RowsPerSec = 1
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if r, err = f.create().Run(ctx); err != nil || r.Reason != oak.ControlledBudgetReached {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestMySQLGuardDeadlineAndRollback(t *testing.T) {
	for _, fault := range []string{"rollback", "expiration", "stop"} {
		t.Run(fault, func(t *testing.T) {
			f := newRunFixture(t, true)
			ctx := context.Background()
			f.fault = fault
			f.req.Remaining.Statement = 100 * time.Millisecond
			var run Runner
			f.hooks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) {
				permit := StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}
				switch fault {
				case "rollback":
					return permit, replication.ErrLagYield
				case "expiration":
					<-ctx.Done()
				case "stop":
					run.Stop()
				}
				return permit, nil
			}
			run = f.create()
			r, err := run.Run(ctx)
			if err == nil || r.Effect != NoWrite || f.deletes != 0 || r.ConfirmedRows != 0 || r.DurableCursor != nil {
				t.Fatalf("result=%+v err=%v", r, err)
			}
			if fault == "rollback" && (!errors.Is(err, ErrRollback) || !errors.Is(err, replication.ErrLagYield)) {
				t.Fatal(err)
			}
			if fault == "expiration" && r.Reason != oak.ControlledTimeout {
				t.Fatal(r)
			}
			if fault == "stop" && r.Reason != oak.ControlledCanceled {
				t.Fatal(r)
			}
		})
	}
}

func TestMySQLResampleOnlyOutsideTransaction(t *testing.T) {
	f := newRunFixture(t, true)
	now := time.Unix(1700000000, 0)
	probes := 0
	samples := []time.Duration{time.Second, 0, time.Second, time.Second, 0}
	p := probeForMySQL(func(context.Context) (replication.Snapshot, error) {
		if f.inTx || probes >= len(samples) {
			t.Fatal("probe inside transaction or after exhausted budget")
		}
		now = now.Add(time.Second)
		v := samples[probes]
		probes++
		return replication.Snapshot{Healthy: true, ObservedAt: now, Max: v}, nil
	})
	gate := oak.BeforeBatchGuard(p, replication.Policy{MaxLag: time.Second, SampleTTL: time.Second, MaxWait: 3 * time.Second, OnUnavailable: "wait"}, time.Nanosecond, func() time.Time { return now })
	calls := 0
	f.hooks.LagGuard = func(ctx context.Context, b oak.ControlledBatch) error { calls++; return gate(ctx, b) }
	r, err := f.create().Run(context.Background())
	if !errors.Is(err, replication.ErrLagYield) || r.Reason != oak.ControlledGuardDenied || r.Phase != "lag" || calls != 2 || probes != 5 || r.ConfirmedRows != 2 || r.CommittedRows != 2 || f.deletes != 1 || len(f.receipts) != 1 || r.DurableCursor.Number != 1 {
		t.Fatalf("%+v err=%v calls=%d probes=%d", r, err, calls, probes)
	}
	t.Logf("gates=%d probes=%d deletes=%d confirmed=%d cursor=%d", calls, probes, f.deletes, r.ConfirmedRows, r.DurableCursor.Number)
}

type probeForMySQL func(context.Context) (replication.Snapshot, error)

func (p probeForMySQL) Probe(ctx context.Context) (replication.Snapshot, error) { return p(ctx) }
func (probeForMySQL) Close() error                                              { return nil }
