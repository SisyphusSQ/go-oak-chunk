//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

func adaptiveRunner(t *testing.T, f *obFixture) *obRun {
	t.Helper()
	r := pressureRunner(t, f)
	if !r.SetPartitionPacingV3() || r.SetPartitionPacingV3() {
		t.Fatal("adaptive pacing refused")
	}
	return r
}

// A fixed four-slot pipeline cannot reach the approved peak. Opening all
// eight immediately, or restarting at full width after a rollback, also fails.
func TestOBAdaptiveDeleteConcurrency(t *testing.T) {
	for _, tc := range []struct {
		name     string
		writers  int
		timeout  uint16
		feedback bool
	}{
		{"stable", 8, 0, false}, {"approved_six", 6, 0, false}, {"approved_two", 2, 0, false},
		{"delete_timeout", 8, 4012, false}, {"lock_wait", 8, 1205, false},
		{"feedback_timeout", 8, 4012, true}, {"feedback_lock_wait", 8, 1205, true},
		{"feedback_six", 6, 0, true}, {"feedback_four", 4, 4012, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, tc.writers)
				rows := int64(480)
				latency := 100 * time.Millisecond
				if tc.feedback {
					rows = 1600
					latency = time.Second
					f.req.Window.End = time.Now().UTC().Add(10 * time.Minute)
				}
				f.maxKey = rows
				f.req.Remaining.Rows = &rows
				f.hooks.RecoverDeleteTimeout = true
				var active, peak, warm, retryPeak, recovered atomic.Int32
				var released, after atomic.Int32
				var injected atomic.Bool
				f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
					if d.ErrorNumber != tc.timeout || f.deleteRollbacks.Load() != 1 || !released.CompareAndSwap(0, int32(b.Number)) {
						t.Error("unexpected release")
					}
					return nil
				}
				f.deleteResult = func(int64) (driver.Result, error) {
					n := active.Add(1)
					defer active.Add(-1)
					update := func(v *atomic.Int32) {
						for old := v.Load(); old < n && !v.CompareAndSwap(old, n); old = v.Load() {
						}
					}
					update(&peak)
					if f.writes.Load() <= 32 {
						update(&warm)
					}
					if released.Load() != 0 {
						if after.Add(1) <= 32 {
							update(&retryPeak)
						}
						update(&recovered)
					}
					if tc.timeout != 0 && n == int32(tc.writers) && injected.CompareAndSwap(false, true) {
						time.Sleep(10 * time.Millisecond)
						return nil, &mysql.MySQLError{Number: tc.timeout}
					}
					time.Sleep(latency)
					return driver.RowsAffected(1), nil
				}
				r := adaptiveRunner(t, f)
				if tc.feedback && !r.SetPartitionPacingV4(4200) {
					t.Fatal("feedback registration")
				}
				out, err := r.Run(t.Context())
				t.Logf("initial=%d peak=%d after timeout=%d recovered=%d rows=%d", warm.Load(), peak.Load(), retryPeak.Load(), recovered.Load(), out.ConfirmedRows)
				if err != nil || out.Frozen || out.ConfirmedRows != rows || len(f.receipts) != int(rows) || len(out.Pending)+len(out.Deferred) != 0 {
					t.Fatalf("settlement: err=%v receipts=%d pending=%d deferred=%d", err, len(f.receipts), len(out.Pending), len(out.Deferred))
				}
				if warm.Load() != int32(min(4, tc.writers)) || peak.Load() != int32(tc.writers) {
					t.Fatal("wrong initial or peak concurrency")
				}
				if tc.timeout != 0 && (released.Load() == 0 || retryPeak.Load() != int32(tc.writers/2) || recovered.Load() != int32(tc.writers)) {
					t.Fatal("missing pressure backoff or recovery")
				}
				for i, rc := range f.receipts {
					want := i + 1
					if released.Load() > 0 && want >= int(released.Load()) {
						want++
					}
					if rc.Number != want || rc.CommittedRows != int64(i+1) {
						t.Fatalf("receipt %d: batch=%d committed=%d", i, rc.Number, rc.CommittedRows)
					}
				}
			})
		})
	}
}

func TestOBAdaptiveWidthStepsAndPressure(t *testing.T) {
	f := independentFixture(t, 8)
	r := adaptiveRunner(t, f)
	p := &obPipeline{obRun: r, width: 4}
	steady := &obTurn{finished: time.Now()}
	for _, step := range []struct{ width, receipts int }{{4, 32}, {5, 40}, {6, 48}, {7, 56}} {
		for range step.receipts - 1 {
			p.tuneWidth([]*obTurn{steady}, time.Time{})
		}
		if p.width != step.width {
			t.Fatalf("raised width before %d confirmations: %d", step.receipts, p.width)
		}
		p.tuneWidth([]*obTurn{steady}, time.Time{})
		if p.width != step.width+1 {
			t.Fatalf("expected one step from %d, got %d", step.width, p.width)
		}
	}
	slow := &obTurn{finished: steady.finished}
	slow.deleteDiag.Elapsed = 2250 * time.Millisecond
	p.tuneWidth([]*obTurn{slow}, time.Time{})
	if p.width != 4 {
		t.Fatal("slow DELETE did not halve admission", p.width)
	}
	p.recoverWidth(31)
	steady.finished = steady.finished.Add(time.Second)
	early := &obTurn{finished: steady.finished.Add(-750 * time.Millisecond)}
	p.tuneWidth([]*obTurn{steady, early}, time.Time{})
	if p.width != 2 || p.clean != 0 {
		t.Fatal("gap did not reset stable progress", p.width, p.clean)
	}
	p.settlingDrain = true
	p.recoverWidth(16)
	if p.width != 2 || p.clean != 0 {
		t.Fatal("drain counted as stable progress")
	}
	p.settlingDrain = false
	p.tuneWidth([]*obTurn{slow}, time.Time{})
	if p.width != 2 {
		t.Fatal("below minimum", p.width)
	}
}

func TestOBAdaptiveRequiresPressurePolicy(t *testing.T) {
	f := independentFixture(t, 8)
	r := receptionRunner(t, f, true)
	if !r.SetPartitionPacingV1() || r.SetPartitionPacingV3() || !r.SetPartitionPacingV2() {
		t.Fatal("invalid capability order")
	}
	out, err := r.Run(t.Context())
	if err != nil || out.ConfirmedRows != 16 || r.SetPartitionPacingV3() {
		t.Fatal("late activation", err, out.ConfirmedRows)
	}
}

// A late event for a writer that finished early can land in the next
// collection. It still waited on the previous prefix and must not raise width.
func TestOBAdaptivePressureAcrossCollections(t *testing.T) {
	r := adaptiveRunner(t, independentFixture(t, 8))
	p := &obPipeline{obRun: r, width: 4, clean: 30}
	now := time.Now()
	for _, end := range []time.Time{now, now.Add(-800 * time.Millisecond)} {
		prefix := []*obTurn{{finished: end}}
		previousThrough := p.receiptThrough
		p.collect(prefix)
		p.tuneWidth(prefix, previousThrough)
	}
	if p.width != 2 || p.clean != 0 {
		t.Fatal("missed cross-group gap", p.width, p.clean)
	}
}

// Virtual time compares identical work and checks the shared token bucket.
// One row represents one batch. This is not a database throughput estimate.
func TestOBAdaptiveSharedRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := func(adaptive bool, rate int64) time.Duration {
			f := independentFixture(t, 8)
			rows := int64(320)
			f.maxKey = rows
			f.req.Remaining.Rows = &rows
			f.req.Remaining.RowsPerSec = rate
			f.deleteResult = func(int64) (driver.Result, error) {
				time.Sleep(600 * time.Millisecond)
				return driver.RowsAffected(1), nil
			}
			r := pressureRunner(t, f)
			if adaptive && !r.SetPartitionPacingV3() {
				t.Fatal("adaptive pacing refused")
			}
			start := time.Now()
			out, err := r.Run(t.Context())
			if err != nil || out.ConfirmedRows != rows || len(f.receipts) != int(rows) {
				t.Fatal(err, out.ConfirmedRows)
			}
			elapsed := time.Since(start)
			// At most eight initial credits, then one global refill rate.
			if elapsed < time.Duration(rows-8)*time.Second/time.Duration(rate) {
				t.Fatal("exceeded shared rate", elapsed)
			}
			return elapsed
		}
		fixed := run(false, 10000)
		adaptive := run(true, 10000)
		limited := run(true, 6)
		t.Logf("320 batches: fixed=%v adaptive=%v limited=%v", fixed, adaptive, limited)
		if adaptive >= fixed || limited <= adaptive {
			t.Fatal("expected stable acceleration within the shared rate")
		}
	})
}

func TestOBAdaptiveColdBurst(t *testing.T) {
	for _, ttl := range []time.Duration{0, time.Millisecond} {
		t.Run(ttl.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 8)
				rows := int64(320)
				f.maxKey = rows
				f.req.Remaining.Rows = &rows
				f.req.CatalogRecheckInterval = ttl
				var checks, active, peak, writes, writePeak atomic.Int32
				observe := func(n int32, maxSeen *atomic.Int32) {
					for old := maxSeen.Load(); old < n && !maxSeen.CompareAndSwap(old, n); old = maxSeen.Load() {
					}
				}
				f.probe = func(_ int64, q string, tx bool) error {
					if tx && q == obTableIDSQL {
						checks.Add(1)
						observe(active.Add(1), &peak)
						defer active.Add(-1)
						time.Sleep(20 * time.Millisecond)
					}
					return nil
				}
				f.deleteResult = func(int64) (driver.Result, error) {
					observe(writes.Add(1), &writePeak)
					defer writes.Add(-1)
					time.Sleep(150 * time.Millisecond)
					return driver.RowsAffected(1), nil
				}
				out, err := adaptiveRunner(t, f).Run(t.Context())
				t.Logf("checks=%d peak=%d DELETE peak=%d", checks.Load(), peak.Load(), writePeak.Load())
				if err != nil || out.ConfirmedRows != rows || int64(checks.Load()) != rows || peak.Load() > 4 || writePeak.Load() != 8 {
					t.Fatal("cold-check bound or progress", err, out.ConfirmedRows)
				}
			})
		})
	}
}

func TestOBAdaptiveSingleBackoffPerHead(t *testing.T) {
	p := &obPipeline{obRun: adaptiveRunner(t, independentFixture(t, 8)), width: 8}
	now := time.Now()
	head := &obTurn{finished: now}
	head.deleteDiag.Elapsed = 2300 * time.Millisecond
	p.tuneWidth([]*obTurn{head}, time.Time{})
	early := &obTurn{finished: now.Add(-time.Second)}
	p.tuneWidth([]*obTurn{early}, now)
	if p.width != 4 || p.clean != 0 {
		t.Fatal("same delay penalized twice or counted as stable", p.width, p.clean)
	}
	p.tuneWidth([]*obTurn{{finished: now.Add(time.Second)}, {finished: now}}, now)
	if p.width != 2 {
		t.Fatal("new delay did not back off", p.width)
	}
}

func TestOBAdaptiveMultiTimeoutAndStop(t *testing.T) {
	for _, mode := range []string{"pair", "stop", "drain"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 8)
				rows := int64(480)
				f.maxKey = rows
				f.req.Remaining.Rows = &rows
				f.hooks.RecoverDeleteTimeout = true
				var r *obRun
				var active, released, after, retryPeak atomic.Int32
				var fired atomic.Bool
				// Multiple overlapping calls can each have observed seven
				// active writers. Select exactly one peer of the eighth.
				pair := make(chan struct{}, 1)
				f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
					if d.ErrorNumber != 4012 || f.deleteRollbacks.Load() != 2 {
						t.Error("missing rollback evidence")
					}
					released.Add(1)
					return nil
				}
				f.hooks.ReleaseTerminalLockWait = func(context.Context, Batch, OBDeleteDiagnostic) error { t.Error("terminal release"); return ErrReceipt }
				f.deleteResult = func(int64) (driver.Result, error) {
					n := active.Add(1)
					defer active.Add(-1)
					if released.Load() > 0 && after.Add(1) <= 24 {
						for old := retryPeak.Load(); old < n && !retryPeak.CompareAndSwap(old, n); old = retryPeak.Load() {
						}
					}
					if n == 8 && fired.CompareAndSwap(false, true) {
						switch mode {
						case "stop":
							r.Stop()
						case "pair":
							pair <- struct{}{}
							return nil, &mysql.MySQLError{Number: 4012}
						}
					}
					if mode == "pair" && n == 7 {
						select {
						case <-pair:
							return nil, &mysql.MySQLError{Number: 4012}
						case <-time.After(100 * time.Millisecond):
						}
					} else {
						time.Sleep(100 * time.Millisecond)
					}
					return driver.RowsAffected(1), nil
				}
				r = adaptiveRunner(t, f)
				if mode == "drain" {
					end := time.Now().Add(50 * time.Second)
					r.now = func() time.Time {
						if fired.Load() {
							return end
						}
						return time.Now()
					}
					if !r.SetPartitionDrainDeadlineV1(end) {
						t.Fatal("deadline")
					}
				}
				out, err := r.Run(t.Context())
				if !fired.Load() || active.Load() != 0 || r.Wait(t.Context()) != nil || out.ConfirmedRows != int64(len(f.receipts)) || int(f.commits.Load()) != len(f.receipts) {
					t.Fatal("unjoined or unaccounted writes", err, out.ConfirmedRows)
				}
				if mode == "stop" {
					// Hard cancellation interrupts eight DELETEs. Keep every
					// unacknowledged batch for reconciliation, never replay it.
					if !errors.Is(err, context.Canceled) || len(out.Pending) != 8 || out.ConfirmedRows+8 != int64(f.writes.Load()) || released.Load() != 0 {
						t.Fatal("lost interrupted batches", err, out.ConfirmedRows, len(out.Pending))
					}
					return
				}
				if err != nil || out.Frozen || len(out.Pending)+len(out.Deferred) != 0 {
					t.Fatal("incomplete settlement", err, out.ConfirmedRows)
				}
				if mode == "pair" {
					if released.Load() != 2 || retryPeak.Load() != 4 || out.ConfirmedRows != rows {
						t.Fatal("expected one reduction", released.Load(), retryPeak.Load(), out.ConfirmedRows)
					}
				} else if out.Phase != "ob_time_budget" || out.ConfirmedRows >= rows || out.ConfirmedRows != int64(f.writes.Load()) {
					t.Fatal("failed to drain", out.Phase, out.ConfirmedRows)
				}
			})
		})
	}
}
