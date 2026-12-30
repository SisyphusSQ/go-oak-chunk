package periodic

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestOBProxySafetySamplingScope(t *testing.T) {
	f := obWriters(t, 2, true)
	var inside, outside, tableInside, tableOutside atomic.Int32
	const hint = "/*+ DYNAMIC_SAMPLING(0) */ "
	if strings.Contains(planSafetyQuery, "DYNAMIC_SAMPLING") {
		t.Fatal("OceanBase hint reached MySQL")
	}
	f.probe = func(_ int64, q string, inTx bool) error {
		if q == obTableIDSQL {
			const tableCheck = "IF(MIN(TABLE_ID)=MAX(TABLE_ID) AND COUNT(TABLE_ID)=COUNT(*),MIN(TABLE_ID),0) FROM oceanbase.DBA_OB_TABLE_LOCATIONS WHERE DATABASE_NAME=? AND TABLE_NAME=? AND BINARY DATABASE_NAME=BINARY ? AND BINARY TABLE_NAME=BINARY ? AND TABLE_TYPE='USER TABLE'"
			if q != "SELECT "+hint+tableCheck {
				t.Error("table ID query lost its sampling hint or changed the identity check")
			}
			if inTx {
				tableInside.Add(1)
			} else {
				tableOutside.Add(1)
			}
			return nil
		}
		if !strings.Contains(q, "information_schema.USER_PRIVILEGES") {
			if strings.Contains(q, "DYNAMIC_SAMPLING") {
				t.Error("sampling hint outside the table ID and safety checks")
			}
			return nil
		}
		if !strings.HasPrefix(q, "SELECT "+hint) || strings.Replace(q, hint, "", 1) != planSafetyQuery {
			t.Error("safety query lost its hint or changed the privilege, trigger or reference checks")
		}
		if inTx {
			inside.Add(1)
		} else {
			outside.Add(1)
		}
		return nil
	}
	runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	f.fault = "safety_drops_marker"
	out, err := runner.Run(context.Background())
	if tableInside.Load() == 0 || tableOutside.Load() == 0 {
		t.Fatalf("table ID probes inside=%d outside=%d", tableInside.Load(), tableOutside.Load())
	}
	if !errors.Is(err, ErrIdentity) || out.StructureStage != "ob_tx_binding" || inside.Load() == 0 || outside.Load() == 0 || f.writes.Load() != 0 {
		t.Fatalf("binding guard: err=%v stage=%q inside=%d outside=%d writes=%d", err, out.StructureStage, inside.Load(), outside.Load(), f.writes.Load())
	}
}

func TestOBWaveParallelPrepareAndWaveCallbacks(t *testing.T) {
	f := obTest(t, true)
	f.req.CatalogRecheckInterval = 30 * time.Second
	f.req.Remaining.BatchSize = 1
	rows := int64(2)
	f.req.Remaining.Rows = &rows

	var pinActive, pinPeak atomic.Int32
	pinGate := make(chan struct{})
	var pinOnce sync.Once
	f.onPin = func() {
		cur := pinActive.Add(1)
		for {
			prev := pinPeak.Load()
			if cur <= prev || pinPeak.CompareAndSwap(prev, cur) {
				break
			}
		}
		if cur == 2 {
			pinOnce.Do(func() { close(pinGate) })
		}
		select {
		case <-pinGate:
		case <-time.After(2 * time.Second):
		}
		pinActive.Add(-1)
	}

	var wavePrepares, waveCommits, legacyPrepares, legacyCommits atomic.Int32
	f.hooks.BeforeStatement = func(context.Context, Batch) (StatementPermit, error) {
		legacyPrepares.Add(1)
		return StatementPermit{}, errors.New("unexpected legacy BeforeStatement")
	}
	f.hooks.BeforeStatementWave = func(_ context.Context, batches []Batch) ([]StatementPermit, error) {
		wavePrepares.Add(1)
		permits := make([]StatementPermit, len(batches))
		for i, b := range batches {
			permits[i] = StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}
		}
		return permits, nil
	}
	f.hooks.AfterCommit = func(context.Context, Receipt) error {
		legacyCommits.Add(1)
		return errors.New("unexpected legacy AfterCommit")
	}
	f.hooks.AfterCommitWave = func(_ context.Context, receipts []Receipt) error {
		waveCommits.Add(1)
		f.receipts = append(f.receipts, receipts...)
		return nil
	}

	out, err := f.obRun()
	if err != nil {
		t.Fatalf("obRun failed: %v out=%+v", err, out)
	}
	if out.ConfirmedRows != 2 || out.CommittedRows != 2 || out.Batches != 2 || out.Reason != oak.ControlledBudgetReached {
		t.Fatalf("unexpected result: %+v", out)
	}
	if pinPeak.Load() != 2 {
		t.Fatalf("expected parallel obPrepareTx peak=2, got %d", pinPeak.Load())
	}
	if wavePrepares.Load() != 1 || waveCommits.Load() != 1 {
		t.Fatalf("expected 1 wave prepare and 1 wave commit, got prepare=%d commit=%d", wavePrepares.Load(), waveCommits.Load())
	}
	if legacyPrepares.Load() != 0 || legacyCommits.Load() != 0 {
		t.Fatalf("expected 0 legacy hooks, got prepare=%d commit=%d", legacyPrepares.Load(), legacyCommits.Load())
	}
	if len(f.receipts) != 2 {
		t.Fatalf("expected 2 receipts, got %d", len(f.receipts))
	}
	for i, rc := range f.receipts {
		if rc.Number != i+1 || rc.CommittedRows != int64(i+1) || rc.Batch.Next.Confirmed != rc.CommittedRows {
			t.Fatalf("bad receipt[%d]: %+v", i, rc)
		}
	}

	// Resume from returned cursors for 1 more row.
	f.onPin = nil
	f.req.Resume, f.req.Confirmed, f.req.NextNumber = out.Cursors, out.ConfirmedRows, out.NextNumber
	one := int64(1)
	f.req.Remaining.Rows = &one
	resumed, err := f.obRun()
	if err != nil || resumed.ConfirmedRows != 3 || resumed.Batches != 1 {
		t.Fatalf("resume failed: out=%+v err=%v", resumed, err)
	}
}

func TestOBCatalogRecheckInterval(t *testing.T) {
	// Validation bounds
	t.Run("validation", func(t *testing.T) {
		f := obTest(t, true)
		f.req.CatalogRecheckInterval = -time.Second
		if _, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks); !errors.Is(err, ErrBudget) {
			t.Fatalf("expected ErrBudget for negative interval, got %v", err)
		}
		f.req.CatalogRecheckInterval = time.Minute + time.Second
		if _, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks); !errors.Is(err, ErrBudget) {
			t.Fatalf("expected ErrBudget for >1m interval, got %v", err)
		}
	})

	for _, tc := range []struct {
		name           string
		advance        time.Duration
		wantCatalog    int32
		wantInTxSafety int32
	}{
		{name: "within_ttl_skips_wave2_recheck", advance: 1 * time.Second, wantCatalog: 1, wantInTxSafety: 2},
		{name: "expired_ttl_triggers_wave2_recheck", advance: 31 * time.Second, wantCatalog: 2, wantInTxSafety: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := obTest(t, true)
			f.req.CatalogRecheckInterval = 30 * time.Second
			f.req.Remaining.BatchSize = 1
			rows := int64(4) // 2 waves of 2 batches (obFixture supplies 2 rows per partition)
			f.req.Remaining.Rows = &rows

			var catalogCount, explainCount, inTxTableCount, inTxSafetyCount atomic.Int32
			f.probe = func(_ int64, q string, inTx bool) error {
				switch {
				case q == obColumnsSQL:
					catalogCount.Add(1)
				case strings.HasPrefix(q, "EXPLAIN "):
					explainCount.Add(1)
				case inTx && q == obTableIDSQL:
					inTxTableCount.Add(1)
				case inTx && q == obPlanSafetyQuery:
					inTxSafetyCount.Add(1)
				}
				return nil
			}

			var mu sync.Mutex
			mockNow := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
			f.hooks.BeforeStatementWave = func(_ context.Context, batches []Batch) ([]StatementPermit, error) {
				permits := make([]StatementPermit, len(batches))
				for i, b := range batches {
					permits[i] = StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}
				}
				return permits, nil
			}
			f.hooks.AfterCommitWave = func(_ context.Context, _ []Receipt) error {
				mu.Lock()
				mockNow = mockNow.Add(tc.advance)
				mu.Unlock()
				return nil
			}

			runner, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatalf("NewRun failed: %v", err)
			}
			catalogCount.Store(0)
			explainCount.Store(0)
			inTxTableCount.Store(0)
			inTxSafetyCount.Store(0)

			obR := runner.(*obRun)
			obR.now = func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				return mockNow
			}

			out, err := runner.Run(context.Background())
			if err != nil || out.ConfirmedRows != 4 {
				t.Fatalf("Run failed: out=%+v err=%v", out, err)
			}
			if catalogCount.Load() != tc.wantCatalog {
				t.Fatalf("expected %d catalog rechecks, got %d", tc.wantCatalog, catalogCount.Load())
			}
			if inTxTableCount.Load() != tc.wantInTxSafety {
				t.Fatalf("expected %d in-tx table ID checks, got %d", tc.wantInTxSafety, inTxTableCount.Load())
			}
			if inTxSafetyCount.Load() != tc.wantInTxSafety {
				t.Fatalf("expected %d in-tx safety checks, got %d", tc.wantInTxSafety, inTxSafetyCount.Load())
			}
			// Wave 1 (hasAfter=false): 2 explains; Wave 2 (hasAfter=true): 2 explains => 4.
			if explainCount.Load() != 4 {
				t.Fatalf("expected 4 explains across 2 distinct cursor shapes, got %d", explainCount.Load())
			}
		})
	}
}

func TestOBWaveFailureInvariants(t *testing.T) {
	t.Run("before_batch_mid_wave", func(t *testing.T) {
		f := obTest(t, true)
		f.req.CatalogRecheckInterval = 30 * time.Second
		var waveCalls atomic.Int32
		f.hooks.BeforeBatch = func(_ context.Context, b Batch) error {
			if b.Number == 2 {
				return errors.New("private drain")
			}
			return nil
		}
		f.hooks.BeforeStatementWave = func(context.Context, []Batch) ([]StatementPermit, error) {
			waveCalls.Add(1)
			return nil, nil
		}
		out, err := f.obRun()
		if err == nil || out.Frozen || f.writes.Load() != 0 || waveCalls.Load() != 0 {
			t.Fatalf("unexpected out=%+v err=%v writes=%d waveCalls=%d", out, err, f.writes.Load(), waveCalls.Load())
		}
		if len(out.Pending) != 2 || !out.Dispositions[1].BeforeGuard || !out.Dispositions[2].BeforeGuard {
			t.Fatalf("expected both pending BeforeGuard=true, got %+v", out.Dispositions)
		}
	})

	t.Run("prepare_tx_failure_rolls_back_peer_before_guard", func(t *testing.T) {
		f := obTest(t, true)
		f.req.CatalogRecheckInterval = 30 * time.Second
		f.probe = func(id int64, q string, inTx bool) error {
			if id == 2 && inTx && strings.Contains(q, "LIMIT 0 FOR UPDATE") {
				return errors.New("private pin fail")
			}
			return nil
		}
		var waveCalls atomic.Int32
		f.hooks.BeforeStatementWave = func(context.Context, []Batch) ([]StatementPermit, error) {
			waveCalls.Add(1)
			return nil, nil
		}
		out, err := f.obRun()
		if err == nil || out.Frozen || f.writes.Load() != 0 || waveCalls.Load() != 0 {
			t.Fatalf("unexpected out=%+v err=%v writes=%d waveCalls=%d", out, err, f.writes.Load(), waveCalls.Load())
		}
		if out.StructureStage != "ob_batch_pin" || !out.Dispositions[1].BeforeGuard || !out.Dispositions[2].BeforeGuard {
			t.Fatalf("unexpected stage=%s disps=%+v", out.StructureStage, out.Dispositions)
		}
	})

	t.Run("duplicate_backend_rolls_back_all_before_guard", func(t *testing.T) {
		f := obTest(t, true)
		f.proxy = true
		f.req.CatalogRecheckInterval = 30 * time.Second
		// Re-acquire with proxy routes.
		f.conns = nil
		f.req.Writers = nil
		for i := 1; i <= 2; i++ {
			c := f.obConn(int64(i), true)
			w, err := f.engine.Acquire(context.Background(), c, f.req.Plan.Spec.Target, string(rune('0'+i)))
			if err != nil {
				t.Fatal(err)
			}
			f.conns = append(f.conns, c)
			f.req.Writers = append(f.req.Writers, w)
		}
		f.fault = "duplicate_backend"
		var waveCalls atomic.Int32
		f.hooks.BeforeStatementWave = func(context.Context, []Batch) ([]StatementPermit, error) {
			waveCalls.Add(1)
			return nil, nil
		}
		out, err := f.obRun()
		if !errors.Is(err, ErrIdentity) || out.Frozen || f.writes.Load() != 0 || waveCalls.Load() != 0 || out.StructureStage != "ob_backend_duplicate" {
			t.Fatalf("unexpected out=%+v err=%v writes=%d waveCalls=%d", out, err, f.writes.Load(), waveCalls.Load())
		}
		if !out.Dispositions[1].BeforeGuard || !out.Dispositions[2].BeforeGuard {
			t.Fatalf("expected BeforeGuard=true, got %+v", out.Dispositions)
		}
	})

	t.Run("before_statement_wave_error_rolls_back_all", func(t *testing.T) {
		f := obTest(t, true)
		f.req.CatalogRecheckInterval = 30 * time.Second
		f.hooks.BeforeStatementWave = func(context.Context, []Batch) ([]StatementPermit, error) {
			return nil, errors.New("private guard denied")
		}
		out, err := f.obRun()
		if err == nil || out.Frozen || f.writes.Load() != 0 {
			t.Fatalf("unexpected out=%+v err=%v writes=%d", out, err, f.writes.Load())
		}
		if len(out.Pending) != 2 || out.Dispositions[1].BeforeGuard || out.Dispositions[1].Phase != "guard" || out.Dispositions[1].Effect != NoWrite {
			t.Fatalf("unexpected disps=%+v", out.Dispositions)
		}
	})

	t.Run("partial_write_failure_falls_back_to_per_batch_and_deferred", func(t *testing.T) {
		f := obTest(t, true)
		f.req.CatalogRecheckInterval = 30 * time.Second
		f.fault = "commit"
		f.rendezvous = make(chan struct{})
		var waveCommits, deferredCalls atomic.Int32
		f.hooks.BeforeStatementWave = func(_ context.Context, batches []Batch) ([]StatementPermit, error) {
			permits := make([]StatementPermit, len(batches))
			for i, b := range batches {
				permits[i] = StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}
			}
			return permits, nil
		}
		f.hooks.AfterCommitWave = func(context.Context, []Receipt) error {
			waveCommits.Add(1)
			return nil
		}
		f.hooks.AfterCommit = func(ctx context.Context, rc Receipt) error {
			if OBReceiptDeferred(ctx) {
				deferredCalls.Add(1)
			}
			f.receipts = append(f.receipts, rc)
			return nil
		}
		out, err := f.obRun()
		if err == nil || !out.Frozen || waveCommits.Load() != 0 || deferredCalls.Load() != 1 || len(out.Deferred) != 1 || out.ConfirmedRows != 0 {
			t.Fatalf("unexpected partial failure fallback: out=%+v err=%v waveCommits=%d deferred=%d", out, err, waveCommits.Load(), deferredCalls.Load())
		}
	})

	t.Run("after_commit_wave_error_freezes_without_cursor_advance", func(t *testing.T) {
		f := obTest(t, true)
		f.req.CatalogRecheckInterval = 30 * time.Second
		f.hooks.BeforeStatementWave = func(_ context.Context, batches []Batch) ([]StatementPermit, error) {
			permits := make([]StatementPermit, len(batches))
			for i, b := range batches {
				permits[i] = StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}
			}
			return permits, nil
		}
		f.hooks.AfterCommitWave = func(context.Context, []Receipt) error {
			return errors.New("private receipt fail")
		}
		out, err := f.obRun()
		if !errors.Is(err, ErrReceipt) || !out.Frozen || out.ConfirmedRows != 0 || len(out.Cursors) != 0 || len(out.Pending) != 2 {
			t.Fatalf("unexpected wave receipt error result: out=%+v err=%v", out, err)
		}
		for _, num := range []int{1, 2} {
			d := out.Dispositions[num]
			if d.Effect != Committed || d.Ack != Unconfirmed || d.Phase != "receipt" {
				t.Fatalf("unexpected disp[%d]=%+v", num, d)
			}
		}
	})
}

var _ = sql.ErrConnDone
