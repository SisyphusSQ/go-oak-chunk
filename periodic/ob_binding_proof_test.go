package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOBBindingProofV2(t *testing.T) {
	for _, tc := range []struct{ fault, reason, value, changed, cache string }{
		{"tableid_drops_marker", "marker_value", "zero", "", "miss"},
		{"safety_drops_marker", "marker_value", "zero", "", "miss"},
		{"probe_zero", "marker_value", "zero", "", "miss"},
		{"probe_null", "marker_value", "missing", "", "miss"},
		{"probe_other", "marker_value", "other", "", "miss"},
		{"probe_wrongrow", "marker_value", "zero", "", "miss"},
		{"probe_duplicate", "row_count", "unread", "", "miss"},
		{"probe_late", "timeout", "unread", "", "miss"},
		{"tx_changed", "tx_changed", "one", "transaction", "miss"},
		{"probe_backend_both", "marker_value", "zero", "backend", "miss"},
		{"probe_tx_both", "marker_value", "zero", "transaction", "miss"},
		{"probe_iso_both", "marker_value", "zero", "isolation", "miss"},
		{"expired", "marker_value", "zero", "", "expired"},
		{"expired_table", "marker_value", "zero", "", "expired"},
		{"rotated", "marker_value", "zero", "", "miss"},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.emptyPartition = "p0"
			f.req.CatalogRecheckInterval = 30 * time.Second
			var guard atomic.Int32
			before := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(c context.Context, b []Batch) ([]StatementPermit, error) { guard.Add(1); return before(c, b) }
			ctx := context.Background()
			runner, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := runner.(*obRun)
			f.fault = tc.fault
			if tc.fault == "rotated" || tc.cache == "expired" {
				f.fault = "safety_drops_marker"
				if tc.fault == "expired_table" {
					f.fault = "tableid_drops_marker"
				}
				for _, w := range f.req.Writers {
					id := w.ConnectionID
					if tc.fault == "rotated" {
						id += 10000
					}
					r.verifiedBackends[id] = time.Now().Add(-31 * time.Second)
				}
			}
			var got map[string]string
			count := 0
			cb := func(point, reason string, batch, slot, deadline int, registered bool, _ map[string]time.Duration, proof map[string]string) {
				count++
				if point != "after_safety" || reason != tc.reason || batch != 1 || slot < 1 || slot > 2 || registered || deadline != 0 {
					t.Error(point, reason, batch, slot, registered)
				}
				got = proof
			}
			if r.SetPartitionDiagnosticV2(nil) || !r.SetPartitionDiagnosticV2(cb) || r.SetPartitionDiagnosticV2(cb) || r.SetPartitionDiagnosticV1(func(string, string, int, int, int, bool, map[string]time.Duration) {}) {
				t.Fatal("registration")
			}
			out, err := r.Run(ctx)
			if !errors.Is(err, ErrIdentity) || out.StructureStage != "ob_tx_binding" || guard.Load() != 0 || f.writes.Load() != 0 || len(f.receipts) != 0 || out.ConfirmedRows != 0 || out.Frozen || count != 1 {
				t.Fatal(err, out.StructureStage, count)
			}
			want := map[string]string{"version": "2", "value": tc.value, "name": "match", "source": "match", "flags": "match", "modified": "cold", "state": "same", "backend": "same", "transaction": "same", "isolation": "same", "cache": tc.cache, "clear": "unknown", "previous": "no_baseline"}
			if tc.changed != "" {
				want[tc.changed] = "changed"
			}
			if tc.fault == "probe_wrongrow" {
				want["name"] = "mismatch"
				want["source"] = "mismatch"
				want["modified"] = "other"
			}
			if tc.value == "unread" {
				want["name"] = "unknown"
				want["source"] = "unknown"
				want["flags"] = "unknown"
				want["modified"] = "unread"
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got %v want %v", got, want)
			}
		})
	}
}

func TestOBProofPrepareRotation(t *testing.T) {
	for _, mode := range []string{"safety_drops_marker", "switch", "switch_drop"} {
		t.Run(mode, func(t *testing.T) {
			f := independentFixture(t, 2)
			ctx := context.Background()
			runner, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := runner.(*obRun)
			var n atomic.Int32
			f.probe = func(_ int64, q string, tx bool) error {
				if tx && q == obPlanSafetyQuery {
					n.Add(1)
				}
				return nil
			}
			p := obPipeline{obRun: r, events: make(chan *obTurn, 1), lastPreparedBackend: make([]uint64, 2)}
			for pass := 0; pass < 2; pass++ {
				if pass == 1 {
					f.fault = mode
				}
				turn := &obTurn{obJob: obJob{conn: r.conns[0], writer: r.req.Writers[0], previousBackend: p.lastPreparedBackend[0]}}
				_, cancel, err := r.obPrepareTx(ctx, &turn.obJob, false)
				if turn.tx != nil {
					if e := turn.tx.Rollback(); e != nil {
						t.Fatal(e)
					}
				}
				if cancel != nil {
					cancel()
				}
				turn.err = err
				turn.preparedOK = err == nil
				p.events <- turn
				p.receive()
				if pass == 1 && mode == "switch_drop" {
					if !errors.Is(err, ErrIdentity) || turn.bindingPoint != "after_safety" || turn.proof.marker.value != "zero" || p.lastPreparedBackend[0] != turn.previousBackend {
						t.Fatal(err, turn.proof)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				if pass == 1 {
					if mode == "safety_drops_marker" {
						if turn.proof.cache != "hit" || turn.proof.previous != "same" || n.Load() != 1 {
							t.Fatal(turn.proof)
						}
					} else if turn.proof.cache != "miss" || turn.proof.previous != "changed" || n.Load() != 2 {
						t.Fatal(turn.proof)
					}
				}
			}
			if f.writes.Load() != 0 {
				t.Fatal("unexpected write")
			}
		})
	}
}

func TestOBProofCallbackBoundary(t *testing.T) {
	for _, fault := range []string{"marker_duplicate", "ignored_options", "commit_binding_lost", "multiple_states"} {
		t.Run(fault, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.emptyPartition = "p0"
			ctx := context.Background()
			runner, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			f.fault = fault
			var got map[string]string
			var at string
			r := runner.(*obRun)
			if !r.SetPartitionDiagnosticV2(func(point, _ string, _, _, _ int, _ bool, _ map[string]time.Duration, m map[string]string) {
				got = m
				at = point
				panic("callback")
			}) {
				t.Fatal("install")
			}
			out, err := r.Run(ctx)
			if err == nil || got == nil {
				t.Fatal("not rejected")
			}
			switch fault {
			case "commit_binding_lost":
				if at != "after_delete" || !out.Frozen || !errors.Is(err, ErrCommitUnknown) || len(out.Pending) == 0 {
					t.Fatal(err, at, out.Frozen)
				}
			case "ignored_options":
				if at != "after_pin" || got["transaction"] != "no_baseline" || got["backend"] != "no_baseline" {
					t.Fatal(at, got)
				}
			default:
				if at != "before_begin" || got["value"] != "unread" || got["cache"] != "unchecked" {
					t.Fatal(at, got)
				}
			}
		})
	}
}

func TestOBProofNoAdditionalSQL(t *testing.T) {
	for _, warm := range []bool{false, true} {
		var baseline []string
		for _, v2 := range []bool{false, true} {
			f := independentFixture(t, 2)
			// Reserve exactly one batch. With two batches an empty peer can
			// retire first and the next turn may use a different, cold slot.
			one := int64(1)
			f.req.Remaining.Rows = &one
			ctx := context.Background()
			rr, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			var mu sync.Mutex
			var qs []string
			configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
				exec := s.exec
				s.exec = func(q string, args []driver.NamedValue) (driver.Result, error) {
					mu.Lock()
					qs = append(qs, q)
					mu.Unlock()
					return exec(q, args)
				}
			})
			f.probe = func(_ int64, q string, tx bool) error {
				if tx {
					mu.Lock()
					qs = append(qs, q)
					mu.Unlock()
				}
				return nil
			}
			if warm {
				f.fault = "safety_drops_marker"
				r.rememberLimit(3 * time.Second)
				for _, w := range f.req.Writers {
					r.markBackendSafetyVerified(w.ConnectionID)
				}
			}
			if v2 {
				r.SetPartitionDiagnosticV2(func(string, string, int, int, int, bool, map[string]time.Duration, map[string]string) {
					t.Error("unexpected diagnostic")
				})
			} else {
				r.SetPartitionDiagnosticV1(func(string, string, int, int, int, bool, map[string]time.Duration) { t.Error("unexpected diagnostic") })
				if r.SetPartitionDiagnosticV2(func(string, string, int, int, int, bool, map[string]time.Duration, map[string]string) {}) {
					t.Fatal("duplicate")
				}
			}
			if _, err = r.Run(ctx); err != nil || f.writes.Load() != 1 || f.commits.Load() != 1 {
				t.Fatal(err)
			}
			if !v2 {
				baseline = qs
			} else if len(qs) == 0 || !reflect.DeepEqual(qs, baseline) {
				t.Errorf("transaction SQL changed warm=%t, got %d statements, want %d", warm, len(qs), len(baseline))
			}
		}
	}
}

func TestOBProofEightSlotsAndInvalidation(t *testing.T) {
	f := independentFixture(t, 8)
	ctx := context.Background()
	rr, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	r := rr.(*obRun)
	budgets := 0
	cb := func(_, reason string, _, _, _ int, _ bool, _ map[string]time.Duration, m map[string]string) {
		if reason != "budget" || m != nil {
			t.Error("unexpected evidence")
		}
		budgets++
	}
	if !r.SetPartitionDiagnosticV2(cb) {
		t.Fatal("not installed")
	}
	p := obPipeline{obRun: r}
	p.report(&obTurn{}, "before_commit", "budget", 1, 1, time.Now(), time.Time{})
	if budgets != 1 {
		t.Fatal(budgets)
	}
	out, err := r.Run(ctx)
	if err != nil || out.ConfirmedRows != 16 || len(out.Pending) != 0 || len(f.receipts) != 16 || budgets != 1 || r.SetPartitionDiagnosticV2(cb) {
		t.Fatal(err)
	}
	r.refreshBudget()
	if _, st, why := r.backendSafetyStatus(f.req.Writers[0].ConnectionID); st != "miss" || why != "budget" {
		t.Error(st, why)
	}
	r.req.CatalogRecheckInterval = 0
	if _, st, _ := r.backendSafetyStatus(1); st != "disabled" {
		t.Error(st)
	}
}
