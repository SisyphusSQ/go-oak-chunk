package periodic

import (
	"context"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestOBRecoveryLimits(t *testing.T) {
	if !(OBEngine{}).SupportsResumedPartitionRecoveryV1() {
		t.Fatal("missing resumed recovery capability")
	}
	var b obRecovery
	for i := 0; i < 3; i++ {
		if b.limit() != "" {
			t.Fatal(i)
		}
		b.consume()
	}
	if b.limit() != "consecutive" || !b.streakHit {
		t.Fatal("fourth consecutive no-progress cycle must stop")
	}
	// Resetting streak on committed progress permits >8 total and >4 rapid
	// recoveries without tripping any fixed total or sliding-window cap.
	for cycle := 0; cycle < 15; cycle++ {
		b.streak = 0
		if b.limit() != "" || b.streakHit {
			t.Fatalf("unexpected stop after commit reset at cycle=%d total=%d", cycle, b.total)
		}
		b.consume()
	}
	if b.total != 18 {
		t.Fatalf("unexpected total=%d", b.total)
	}
	// Another 3 consecutive no-progress cycles still trip the breaker.
	b.streak = 0
	for i := 0; i < 3; i++ {
		if b.limit() != "" {
			t.Fatal(i)
		}
		b.consume()
	}
	if b.limit() != "consecutive" || !b.streakHit {
		t.Fatal("consecutive breaker did not trip after unbounded progress")
	}
}

func TestOBRecoveryV1(t *testing.T) {
	for _, mode := range []string{"recover", "cancel", "lost", "panic", "exhaust"} {
		t.Run(mode, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.emptyPartition, f.txLimitMicros = "p0", 240000
			rows := int64(1)
			f.req.Remaining.Rows = &rows
			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				if bs[0].Number <= 2 || mode == "exhaust" {
					time.Sleep(175 * time.Millisecond)
				}
				return permit(ctx, bs)
			}
			released := 0
			f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, age time.Duration) error {
				released++
				if b.Number != released {
					t.Error("gap")
				}
				return nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			rr, e := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
			if e != nil {
				t.Fatal(e)
			}
			r := rr.(*obRun)
			r.SetCommitBudgetRelease(func(context.Context, Batch, bool) error { return errors.New("unexpected rollback") })
			confirm := func(_ context.Context, id int, limit string, bs []Batch, es []Effect, rows int64, next int) error {
				if len(bs) != 1 || es[0] != NoWrite || id != released || next != id+1 || rows != 0 || (limit != "") != (id == 4) {
					t.Errorf("bad evidence %v %s", id, limit)
				}
				switch mode {
				case "lost":
					return ErrReceipt
				case "panic":
					panic("private")
				case "cancel":
					cancel()
				}
				return nil
			}
			if !r.SetPartitionRecoveryV1(confirm, func(context.Context, []Batch) error { return nil }) {
				t.Fatal("install")
			}
			out, err := r.Run(ctx)
			total, totalHit, rateHit, streakHit := r.PartitionRecoveryStatsV1()
			if total != r.recovery.total || totalHit || rateHit || streakHit != (mode == "exhaust") {
				t.Fatal("restart telemetry", total, totalHit, rateHit, streakHit)
			}
			switch mode {
			case "recover":
				if err != nil || out.ConfirmedRows != 1 || released != 2 || out.Frozen || r.recovery.streak != 0 {
					t.Fatalf("recovery %v %d %+v", err, released, out)
				}
			case "exhaust":
				if err != ErrOBTransactionBudget || out.Frozen || released != 4 || out.Ack != Durable ||
					out.Effect != NoWrite || out.Phase != "guard" || out.Reason != oak.ControlledGuardDenied || len(out.Pending) != 0 {
					t.Fatal(err, released, out.Phase, out.Reason, out.Effect, out.Ack)
				}
			case "cancel":
				if err == nil || r.recovery.total != 0 || released != 1 {
					t.Fatal(err, released)
				}
			default:
				if !errors.Is(err, ErrOBRecoveryUnconfirmed) || !out.Frozen || out.Ack != Unconfirmed || released != 1 {
					t.Fatal(err, released)
				}
			}
		})
	}
}

func TestOBIndependentBindingDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		fault, reason string
		registered    bool
	}{
		{"unknown_isolation", "isolation_unsupported", false}, {"binding_warning", "warnings", false}, {"binding_error", "timeout", false}, {"binding_missing", "marker_value", false}, {"marker_empty", "row_count", false}, {"tx_changed", "tx_changed", false}, {"commit_tx_changed", "tx_changed", true}, {"missing_tx", "tx_missing", false}, {"multiple_states", "row_count", false},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.emptyPartition, f.fault = "p0", tc.fault
			rr, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			var got string
			cb := func(point, reason string, n, slot, _ int, registered bool, _ map[string]time.Duration) {
				if n != 1 || slot < 1 || registered != tc.registered || tc.registered && (point != "after_permit" && point != "after_delete") {
					t.Errorf("unexpected sample %d %d %v %s", n, slot, registered, point)
				}
				got = reason
			}
			if !r.SetPartitionDiagnosticV1(cb) || r.SetPartitionDiagnosticV1(cb) {
				t.Fatal("installation")
			}
			result, err := r.Run(context.Background())
			if !errors.Is(err, ErrIdentity) || got != tc.reason || result.StructureBatch != 1 || r.SetPartitionCoalescingV1() {
				t.Fatalf("got %s stage=%s err=%v", got, result.StructureStage, err)
			}
		})
	}
}

func TestOBRecoveryProvisionalHolds(t *testing.T) {
	for _, fail := range []bool{false, true} {
		r := &obRun{}
		r.req.Remaining.Receipt = time.Second
		r.recovery = &obRecovery{undo: func(ctx context.Context, bs []Batch) error {
			if len(bs) != 2 || bs[0].Number != 2 || bs[1].Number != 3 {
				t.Error("wrong holds")
			}
			if fail {
				return ErrReceipt
			}
			return nil
		}}
		p := &obPipeline{obRun: r, out: &OBResult{NextNumber: 2}}
		a, b := &obTurn{}, &obTurn{}
		a.batch.Number, b.batch.Number = 2, 3
		p.tentative = []*obTurn{a, b}
		err := p.undoTentative(context.Background())
		if p.out.NextNumber != 2 || p.out.Frozen != fail || errors.Is(err, ErrOBRecoveryUnconfirmed) != fail || !fail && (a.batch.Number != 0 || b.batch.Number != 0 || len(p.tentative) > 0) {
			t.Fatal(err)
		}
	}
}
