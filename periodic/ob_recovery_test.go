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

// Dispatch may stop after the permit check but before ExecContext. A
// committed sibling can reset the breaker, never a gap or a duplicate slot.
func TestOBMixedDispatch(t *testing.T) {
	f := independentFixture(t, 4)
	f.hooks.RecoverDeleteTimeout = true
	f.hooks.ReleaseLockWait = func(context.Context, Batch, OBDeleteDiagnostic) error { return nil }
	f.hooks.ReleaseTerminalLockWait = f.hooks.ReleaseLockWait
	r := &obRun{req: f.req, conns: f.conns, hooks: f.hooks, pressure: true, recovery: &obRecovery{streak: 3}}
	if !r.SetPartitionMixedRecoveryV1(func(context.Context, int, string, []Batch, []Effect, int64, int) error { return nil }) {
		t.Fatal("opt in")
	}
	p := obPipeline{obRun: r, out: &OBResult{NextNumber: 5}}
	jobs := make([]obJob, 4)
	for i, part := range []string{"p0", "p1", "p2", "p3"} {
		j := &jobs[i]
		j.part, j.guardEntered, j.batch.Next.Partition = part, true, part
		j.batch.Number, j.batch.Limit = i+1, 500
		j.deleteStarted = i < 3
		j.phase, j.effect, j.err, j.lockWait = "execute", RolledBack, ErrWrite, true
		j.deleteDiag = OBDeleteDiagnostic{Kind: "server", ErrorNumber: 4012}
	}
	jobs[1].effect, jobs[1].err, jobs[1].lockWait, jobs[1].commitAttempted = Committed, nil, false, true
	jobs[3].phase, jobs[3].effect, jobs[3].err, jobs[3].lockWait = "guard", NoWrite, errOBDispatchBudget, false
	prefix, tail, _, ok := p.mixedDrain(jobs, &obBudgetRound{})
	if !ok || len(prefix) != 3 || len(tail) != 1 || tail[0].batch.Number != 4 {
		t.Fatal("missing continuous dispatch suffix")
	}
	for mode, mutate := range map[string]func([]obJob){
		"unknown":     func(js []obJob) { js[1].effect = Unknown },
		"route":       func(js []obJob) { js[0].structureStage = "ob_tx_commit_route" },
		"duplicate":   func(js []obJob) { js[3].part, js[3].batch.Next.Partition = "p0", "p0" },
		"gap":         func(js []obJob) { js[1].batch.Number++ },
		"started":     func(js []obJob) { js[3].deleteStarted = true },
		"commit":      func(js []obJob) { js[0].commitAttempted = true },
		"peer":        func(js []obJob) { js[2].peerStopped = true },
		"interleaved": func(js []obJob) { js[1], js[3] = js[3], js[1]; js[1].batch.Number, js[3].batch.Number = 2, 4 },
	} {
		js := append([]obJob(nil), jobs...)
		mutate(js)
		if _, _, _, ok := p.mixedDrain(js, &obBudgetRound{}); ok {
			t.Errorf("admitted %s", mode)
		}
	}
	if delay := r.recordLockWait(prefix); delay != 250*time.Millisecond || r.lockWait.total != 2 || r.lockWait.streak != 0 ||
		r.lockWait.limit("p0", 500) != 250 || r.lockWait.limit("p2", 500) != 250 || r.lockWait.limit("p3", 500) != 500 {
		t.Fatal("incorrect timeout charge or batch size")
	}
	// Replacing a 4012 with a budget rollback requires a distinct proof,
	// even when the mixed no-write protocol is already installed.
	r.releaseBudget = func(context.Context, Batch, bool) error { return nil }
	jobs[2].err, jobs[2].lockWait, jobs[2].deleteDiag = ErrOBCommitBudget, false, OBDeleteDiagnostic{}
	if _, _, _, ok := p.mixedDrain(jobs, &obBudgetRound{}); ok {
		t.Fatal("legacy mixed proof accepted a budget rollback")
	}
	r.recovery.rollbackMixed = r.recovery.mixed
	round := obBudgetRound{}
	prefix, tail, _, ok = p.mixedDrain(jobs, &round)
	if !ok || !round.rollbackMixed || round.terminalMixed || len(prefix) != 3 || len(tail) != 1 {
		t.Fatal("lost committed sibling or no-write suffix")
	}
	for mode, mutate := range map[string]func([]obJob){
		"1205":       func(js []obJob) { js[0].deleteDiag.ErrorNumber = 1205 },
		"wrapped":    func(js []obJob) { js[0].lockWait = false },
		"commit":     func(js []obJob) { js[2].commitAttempted = true },
		"unverified": func(js []obJob) { js[2].err = errors.Join(ErrOBCommitBudget, ErrRollback) },
		"duplicate":  func(js []obJob) { js[2].part, js[2].batch.Next.Partition = "p0", "p0" },
		"gap":        func(js []obJob) { js[2].batch.Number++ },
		"no_delete":  func(js []obJob) { js[2].deleteStarted = false },
		"no_wait":    func(js []obJob) { js[0].effect, js[0].err = Committed, nil },
	} {
		js := append([]obJob(nil), jobs...)
		mutate(js)
		var invalid obBudgetRound
		if _, _, _, ok := p.mixedDrain(js, &invalid); ok || invalid.rollbackMixed || invalid.terminalMixed {
			t.Errorf("invalid mixed evidence accepted for %s", mode)
		}
	}
}

func TestOBPartitionRollbackProofContract(t *testing.T) {
	if !(OBEngine{}).SupportsPartitionRollbackProofV1() {
		t.Fatal("missing rollback proof capability")
	}
	confirm := func(context.Context, int, string, []Batch, []Effect, int64, int) error { return nil }
	f := independentFixture(t, 2)
	r := &obRun{req: f.req, recovery: &obRecovery{}}
	if r.SetPartitionRollbackProofV1(confirm) {
		t.Fatal("missing delete budget")
	}
	r.deleteBudget = true
	if r.SetPartitionRollbackProofV1(confirm) {
		t.Fatal("missing mixed confirmation")
	}
	r.recovery.mixed = confirm
	r.req.Remaining.Statement = 4 * time.Second
	if r.SetPartitionRollbackProofV1(confirm) {
		t.Fatal("short statement")
	}
	r.req.Remaining.Statement = 5 * time.Second
	r.req.Writers[1].OBRoute.Proxy = 0
	if r.SetPartitionRollbackProofV1(confirm) {
		t.Fatal("unguarded writer")
	}
	r.req.Writers[1].OBRoute.Proxy = 102
	r.control.started.Store(true)
	if r.SetPartitionRollbackProofV1(confirm) {
		t.Fatal("late opt-in")
	}
}
