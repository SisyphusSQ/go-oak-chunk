package periodic_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	"github.com/SisyphusSQ/go-oak-chunk/v3/periodic"
	"github.com/SisyphusSQ/go-oak-chunk/v3/replication"
)

// A scripted database/sql connector. No credentials, network or global driver.
type script struct {
	events    []string
	reads     int
	commitErr error
	onCommit  func()
}
type rows struct {
	names []string
	data  [][]driver.Value
}

func (r *rows) Columns() []string { return r.names }
func (*rows) Close() error        { return nil }
func (r *rows) Next(dst []driver.Value) error {
	if len(r.data) == 0 {
		return io.EOF
	}
	copy(dst, r.data[0])
	r.data = r.data[1:]
	return nil
}
func (s *script) record(event string)                          { s.events = append(s.events, event) }
func (s *script) Driver() driver.Driver                        { return s }
func (s *script) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (*script) Open(string) (driver.Conn, error)               { return nil, errors.New("unexpected dial") }
func (*script) Close() error                                   { return nil }
func (*script) Prepare(string) (driver.Stmt, error)            { return nil, errors.New("unexpected prepare") }
func (s *script) Begin() (driver.Tx, error)                    { s.record("begin"); return s, nil }
func (s *script) Rollback() error                              { s.record("rollback"); return nil }
func (s *script) Commit() error {
	s.record("commit")
	if s.onCommit != nil {
		s.onCommit()
	}
	return s.commitErr
}
func (s *script) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	s.reads++
	switch {
	case q == "SELECT DATABASE(), @@session.time_zone":
		return &rows{[]string{"schema", "zone"}, [][]driver.Value{{"app", "+00:00"}}}, nil
	case strings.Contains(q, "information_schema.COLUMNS"):
		return &rows{[]string{"name", "type", "key", "engine"}, [][]driver.Value{{"id", "bigint", "PRI", "InnoDB"}, {"ts", "datetime", "", "InnoDB"}}}, nil
	case strings.HasPrefix(q, "SELECT `id` FROM `app`.`events` WHERE `ts` < ?"):
		s.record("read")
		id := int64(1)
		if len(args) == 3 {
			id = args[1].Value.(int64) + 1
		}
		return &rows{[]string{"id"}, [][]driver.Value{{id}}}, nil
	}
	return nil, errors.New("unexpected query")
}
func (s *script) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	s.record("delete")
	if q != "DELETE FROM `app`.`events` WHERE `ts` < ? AND `id` IN (?) LIMIT ?" || args[0].Value != "2026-01-01 00:00:00" || args[2].Value != int64(1) {
		return nil, errors.New("unexpected write")
	}
	return driver.RowsAffected(1), nil
}

func fixture(t *testing.T) (*script, *sql.Conn, periodic.Request, periodic.Hooks) {
	t.Helper()
	s := &script{}
	db := sql.OpenDB(s)
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	req := periodic.Request{
		Config: oak.ControlledConfig{Schema: "app", Table: "events", TimeColumn: "ts", CutoffUTC: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), BatchSize: 1, MaxRows: 2, RowsPerSec: 10000, StatementTimeout: time.Second, MaxDuration: 3 * time.Second},
		Lag:    periodic.LagAdmission{Mode: periodic.LagRequired, PolicyEnabled: true, InventoryVerified: true, ReplicaCount: 1, EvidenceRef: "run-1/policy-2/inventory-3"},
	}
	hooks := periodic.Hooks{
		LagGuard: func(context.Context, oak.ControlledBatch) error { s.record("lag"); return nil },
		BeforeBatch: func(_ context.Context, b oak.ControlledBatch) error {
			if b.Limit != 1 || b.CommittedRows != int64(b.Number-1) {
				t.Errorf("batch %+v", b)
			}
			s.record("prepare")
			return nil
		},
		BeforeStatement: func(_ context.Context, b oak.ControlledBatch) (periodic.StatementPermit, error) {
			s.record("register")
			s.record("authorize")
			return periodic.StatementPermit{Batch: b, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(ctx context.Context, r oak.ControlledReceipt) error {
			if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil || r.AffectedRows != 1 || r.CommittedRows != int64(r.Number) {
				t.Errorf("receipt %+v ctx=%v", r, ctx.Err())
			}
			s.record("receipt")
			return nil
		},
	}
	return s, conn, req, hooks
}

func empty(req *periodic.Request, h *periodic.Hooks) {
	req.Lag.Mode = periodic.LagConfirmedEmpty
	req.Lag.AllowEmpty = true
	req.Lag.ReplicaCount = 0
	h.LagGuard = nil
}

func TestAdmissionRejectsBeforeIO(t *testing.T) {
	for _, tc := range []struct {
		name   string
		want   error
		change func(*periodic.LagAdmission, *periodic.Hooks)
	}{
		{"unspecified", periodic.ErrLagMode, func(a *periodic.LagAdmission, _ *periodic.Hooks) { a.Mode = "" }},
		{"unknown", periodic.ErrLagMode, func(a *periodic.LagAdmission, _ *periodic.Hooks) { a.Mode = "skip" }},
		{"policy", periodic.ErrPolicy, func(a *periodic.LagAdmission, _ *periodic.Hooks) { a.PolicyEnabled = false }},
		{"inventory", periodic.ErrInventory, func(a *periodic.LagAdmission, _ *periodic.Hooks) { a.InventoryVerified = false }},
		{"negative", periodic.ErrInventory, func(a *periodic.LagAdmission, _ *periodic.Hooks) { a.ReplicaCount = -1 }},
		{"evidence", periodic.ErrEvidence, func(a *periodic.LagAdmission, _ *periodic.Hooks) { a.EvidenceRef = "  " }},
		{"prepare", periodic.ErrBeforeBatch, func(_ *periodic.LagAdmission, h *periodic.Hooks) { h.BeforeBatch = nil }},
		{"authorize", periodic.ErrBeforeStatement, func(_ *periodic.LagAdmission, h *periodic.Hooks) { h.BeforeStatement = nil }},
		{"receipt", periodic.ErrAfterCommit, func(_ *periodic.LagAdmission, h *periodic.Hooks) { h.AfterCommit = nil }},
	} {
		for _, mode := range []periodic.LagMode{periodic.LagRequired, periodic.LagConfirmedEmpty} {
			t.Run(string(mode)+"/"+tc.name, func(t *testing.T) {
				s, conn, req, h := fixture(t)
				if mode == periodic.LagConfirmedEmpty {
					empty(&req, &h)
				}
				tc.change(&req.Lag, &h)
				run, err := periodic.NewRun(context.Background(), conn, req, h)
				if !errors.Is(err, tc.want) || run != nil || s.reads != 0 || len(s.events) != 0 {
					t.Fatalf("run=%v err=%v reads=%d events=%v", run, err, s.reads, s.events)
				}
			})
		}
	}
}

func TestModeConflicts(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"missing_guard", periodic.ErrLagGuard}, {"implicit_empty", periodic.ErrLagConflict}, {"not_allowed", periodic.ErrEmptyDenied}, {"nonempty", periodic.ErrLagConflict}, {"extra_guard", periodic.ErrLagConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, conn, req, h := fixture(t)
			guard := h.LagGuard
			switch tc.name {
			case "missing_guard":
				h.LagGuard = nil
			case "implicit_empty":
				req.Lag.ReplicaCount = 0
				req.Lag.AllowEmpty = true
			case "not_allowed":
				empty(&req, &h)
				req.Lag.AllowEmpty = false
			case "nonempty":
				empty(&req, &h)
				req.Lag.ReplicaCount = 1
			case "extra_guard":
				empty(&req, &h)
				h.LagGuard = guard
			}
			run, err := periodic.NewRun(context.Background(), conn, req, h)
			if !errors.Is(err, tc.want) || run != nil || s.reads != 0 || len(s.events) != 0 {
				t.Fatalf("run=%v err=%v reads=%d events=%v", run, err, s.reads, s.events)
			}
		})
	}
}

func TestBatchOrder(t *testing.T) {
	for _, mode := range []periodic.LagMode{periodic.LagRequired, periodic.LagConfirmedEmpty} {
		t.Run(string(mode), func(t *testing.T) {
			s, conn, req, h := fixture(t)
			one := []string{"read", "lag", "prepare", "register", "authorize", "begin", "delete", "commit", "receipt"}
			if mode == periodic.LagConfirmedEmpty {
				empty(&req, &h)
				one = slices.Delete(one, 1, 2)
			}
			run, err := periodic.NewRun(context.Background(), conn, req, h)
			if err != nil {
				t.Fatal(err)
			}
			r, err := run.Run(context.Background())
			if err != nil || r.Batches != 2 || r.CommittedRows != 2 || !slices.Equal(s.events, slices.Concat(one, one)) {
				t.Fatalf("%+v %v %v", r, err, s.events)
			}
			if _, err = run.Run(context.Background()); !errors.Is(err, oak.ErrExecutorAlreadyRun) {
				t.Fatal(err)
			}
			t.Logf("events=%v rows=%d", s.events, r.CommittedRows)
		})
	}
}

func TestDeniedAndUncertain(t *testing.T) {
	denied := errors.New("private detail")
	for _, tc := range []struct {
		name, phase       string
		writes, committed int
		unknown           bool
	}{
		{"lag", "prepare", 0, 0, false}, {"prepare", "prepare", 0, 0, false}, {"registration", "guard", 0, 0, false}, {"lost_lease", "guard", 0, 0, false}, {"empty_lost_lease", "guard", 0, 0, false}, {"commit", "commit", 1, 0, true}, {"receipt", "receipt", 1, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, conn, req, h := fixture(t)
			reject := func(context.Context, oak.ControlledBatch) error { return denied }
			switch tc.name {
			case "lag":
				h.LagGuard = reject
			case "prepare":
				h.BeforeBatch = reject
			case "registration":
				h.BeforeStatement = func(context.Context, oak.ControlledBatch) (periodic.StatementPermit, error) {
					return periodic.StatementPermit{}, denied
				}
			case "empty_lost_lease":
				empty(&req, &h)
				fallthrough
			case "lost_lease":
				h.BeforeStatement = func(_ context.Context, b oak.ControlledBatch) (periodic.StatementPermit, error) {
					s.record("register")
					return periodic.StatementPermit{Batch: b, Registered: true}, denied
				}
			case "commit":
				s.commitErr = denied
			case "receipt":
				h.AfterCommit = func(context.Context, oak.ControlledReceipt) error { s.record("receipt"); return denied }
			}
			run, err := periodic.NewRun(context.Background(), conn, req, h)
			if err != nil {
				t.Fatal(err)
			}
			r, err := run.Run(context.Background())
			writes, receipts := 0, 0
			for _, ev := range s.events {
				if ev == "delete" {
					writes++
				}
				if ev == "receipt" {
					receipts++
				}
			}
			if err == nil || strings.Contains(err.Error(), "private") || r.Phase != tc.phase || r.OutcomeUnknown != tc.unknown || writes != tc.writes || receipts != tc.committed || r.CommittedRows != int64(tc.committed) || r.Batches != tc.committed {
				t.Fatalf("%+v %v events=%v", r, err, s.events)
			}
			t.Logf("phase=%s deletes=%d receipts=%d rows=%d unknown=%v", r.Phase, writes, receipts, r.CommittedRows, r.OutcomeUnknown)
		})
	}
}

type probe func(context.Context) (replication.Snapshot, error)

func (p probe) Probe(ctx context.Context) (replication.Snapshot, error) { return p(ctx) }
func (probe) Close() error                                              { return nil }

func TestRecoveryThenYield(t *testing.T) {
	s, conn, req, h := fixture(t)
	clock := time.Unix(1700000000, 0)
	policy := replication.Policy{MaxLag: time.Second, SampleTTL: time.Second, MaxWait: 3 * time.Second, OnUnavailable: "wait"}
	samples := []time.Duration{time.Second, 0, time.Second, time.Second, 0}
	n := 0
	p := probe(func(context.Context) (replication.Snapshot, error) {
		if n >= len(samples) {
			t.Fatal("unexpected probe")
		}
		s.record("probe")
		clock = clock.Add(time.Second)
		lag := samples[n]
		n++
		return replication.Snapshot{Healthy: true, ObservedAt: clock, Max: lag}, nil
	})
	guard := oak.BeforeBatchGuard(p, policy, time.Millisecond, func() time.Time { return clock })
	h.LagGuard = func(ctx context.Context, b oak.ControlledBatch) error { s.record("lag"); return guard(ctx, b) }
	run, err := periodic.NewRun(context.Background(), conn, req, h)
	if err != nil {
		t.Fatal(err)
	}
	r, err := run.Run(context.Background())
	want := []string{"read", "lag", "probe", "probe", "prepare", "register", "authorize", "begin", "delete", "commit", "receipt", "read", "lag", "probe", "probe", "probe"}
	if !errors.Is(err, replication.ErrLagYield) || r.Reason != oak.ControlledGuardDenied || r.CommittedRows != 1 || r.Batches != 1 || !slices.Equal(s.events, want) {
		t.Fatalf("%+v %v %v", r, err, s.events)
	}
	t.Logf("events=%v rows=%d yield=true", s.events, r.CommittedRows)
}

func TestStopDuringLag(t *testing.T) {
	s, conn, req, h := fixture(t)
	started := make(chan struct{})
	h.LagGuard = func(ctx context.Context, _ oak.ControlledBatch) error { close(started); <-ctx.Done(); return ctx.Err() }
	run, err := periodic.NewRun(context.Background(), conn, req, h)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan oak.ControlledResult, 1)
	go func() { r, _ := run.Run(context.Background()); done <- r }()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	run.Stop()
	run.Stop()
	if err := run.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if r := <-done; r.Reason != oak.ControlledCanceled || r.CommittedRows != 0 || !slices.Equal(s.events, []string{"read"}) {
		t.Fatalf("%+v %v", r, s.events)
	}
}

func TestStopAtCommitStillReceipts(t *testing.T) {
	s, conn, req, h := fixture(t)
	run, err := periodic.NewRun(context.Background(), conn, req, h)
	if err != nil {
		t.Fatal(err)
	}
	s.onCommit = run.Stop
	r, err := run.Run(context.Background())
	if err == nil || r.Reason != oak.ControlledCanceled || r.CommittedRows != 1 || !slices.Equal(s.events, []string{"read", "lag", "prepare", "register", "authorize", "begin", "delete", "commit", "receipt"}) {
		t.Fatalf("%+v %v %v", r, err, s.events)
	}
}

// Even a "healthy" sample accompanied by a probe error is unavailable.
func TestUnavailableProbe(t *testing.T) {
	for _, tc := range []struct {
		name, mode string
		probes     int
		rows       int64
		yield      bool
	}{
		{"invalid_policy", "", 0, 0, false},
		{"yield", "yield", 1, 0, true},
		{"wait_then_recover", "wait", 2, 1, false},
		{"wait_exhausted", "wait", 4, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, conn, req, h := fixture(t)
			req.Config.MaxRows = 1
			now := time.Unix(1700000000, 0)
			calls := 0
			p := probe(func(context.Context) (replication.Snapshot, error) {
				calls++
				if calls > tc.probes {
					t.Fatal("unexpected probe")
				}
				now = now.Add(time.Second)
				snap := replication.Snapshot{Healthy: true, ObservedAt: now}
				if tc.name == "wait_then_recover" && calls == 2 {
					return snap, nil
				}
				return snap, errors.New("unavailable")
			})
			pol := replication.Policy{MaxLag: time.Second, SampleTTL: time.Second, MaxWait: 3 * time.Second, OnUnavailable: tc.mode}
			if tc.mode == "" {
				pol = replication.Policy{}
			}
			h.LagGuard = oak.BeforeBatchGuard(p, pol, time.Millisecond, func() time.Time { return now })
			run, err := periodic.NewRun(context.Background(), conn, req, h)
			if err != nil {
				t.Fatal(err)
			}
			r, err := run.Run(context.Background())
			if calls != tc.probes || errors.Is(err, replication.ErrLagYield) != tc.yield || r.CommittedRows != tc.rows || r.Batches != int(tc.rows) {
				t.Fatalf("calls=%d result=%+v err=%v", calls, r, err)
			}
			if tc.rows == 0 {
				if err == nil || r.Reason != oak.ControlledGuardDenied || !slices.Equal(s.events, []string{"read"}) {
					t.Fatalf("err=%v events=%v", err, s.events)
				}
			} else if err != nil || !slices.Contains(s.events, "receipt") {
				t.Fatalf("err=%v events=%v", err, s.events)
			}
			t.Logf("probes=%d rows=%d yield=%v events=%v", calls, r.CommittedRows, tc.yield, s.events)
		})
	}
}

func TestCancelledGuardCannotPrepare(t *testing.T) {
	s, conn, req, h := fixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.LagGuard = func(context.Context, oak.ControlledBatch) error { cancel(); return nil }
	run, err := periodic.NewRun(ctx, conn, req, h)
	if err != nil {
		t.Fatal(err)
	}
	r, err := run.Run(ctx)
	if err == nil || r.Reason != oak.ControlledCanceled || r.CommittedRows != 0 || !slices.Equal(s.events, []string{"read"}) {
		t.Fatalf("%+v %v %v", r, err, s.events)
	}
}

func TestIncompletePermitNeverWrites(t *testing.T) {
	for _, mode := range []periodic.LagMode{periodic.LagRequired, periodic.LagConfirmedEmpty} {
		for _, missing := range []string{"registration", "authorization", "both", "previous_batch"} {
			t.Run(string(mode)+"/"+missing, func(t *testing.T) {
				s, conn, req, h := fixture(t)
				if mode == periodic.LagConfirmedEmpty {
					empty(&req, &h)
				}
				var permit periodic.StatementPermit
				h.BeforeStatement = func(_ context.Context, b oak.ControlledBatch) (periodic.StatementPermit, error) {
					if b.Number == 1 {
						permit = periodic.StatementPermit{Batch: b, Registered: true, Authorized: true}
						return permit, nil
					}
					s.record("fence")
					if missing != "previous_batch" {
						permit.Batch = b
						permit.Registered = missing == "authorization"
						permit.Authorized = missing == "registration"
					}
					return permit, nil
				}
				run, err := periodic.NewRun(context.Background(), conn, req, h)
				if err != nil {
					t.Fatal(err)
				}
				r, err := run.Run(context.Background())
				if err == nil || r.Reason != oak.ControlledGuardDenied || r.Phase != "guard" || r.CommittedRows != 1 || r.Batches != 1 || s.events[len(s.events)-1] != "fence" {
					t.Fatalf("%+v %v %v", r, err, s.events)
				}
				t.Logf("batch=2 rejected=%s deletes=0 committedRows=%d", missing, r.CommittedRows)
			})
		}
	}
}
