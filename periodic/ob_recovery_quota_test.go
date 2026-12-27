//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

func installFullPartitionStack(t *testing.T, r *obRun, budget func(context.Context, Batch, bool) error, confirm OBConfirmRecovery, undo func(context.Context, []Batch) error) {
	t.Helper()
	if budget == nil {
		budget = func(context.Context, Batch, bool) error { return ErrReceipt }
	}
	if undo == nil {
		undo = func(context.Context, []Batch) error { return nil }
	}
	if !r.SetCommitBudgetRelease(budget) {
		t.Fatal("SetCommitBudgetRelease refused")
	}
	if !r.SetPartitionCoalescingV1() {
		t.Fatal("SetPartitionCoalescingV1 refused")
	}
	if !r.SetPartitionRecoveryV1(confirm, undo) {
		t.Fatal("SetPartitionRecoveryV1 refused")
	}
	if !r.SetPartitionGroupingV1() || !r.SetPartitionCatalogSharingV1() || !r.SetPartitionBurstGroupingV1() ||
		!r.SetPartitionEventReceptionV1() || !r.SetPartitionPacingV1() || !r.SetPartitionPacingV2() {
		t.Fatal("partition grouping/pacing stack refused")
	}
}

// A healthy long-running job that makes committed progress between transient
// pre-DELETE spikes must recover past both the legacy 8-total cap and the
// legacy 4-per-5m sliding-window cap without stopping.
func TestOBRecoveryUnboundedWithProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 2)
		f.emptyPartition = "p0"
		f.txLimitMicros = 300000
		f.maxKey = 20
		rows := int64(8)
		f.req.Remaining.Rows = &rows

		// Recovery bursts before each committed batch:
		// 2 + 2 + 3 + 1 + 1 + 1 + 1 + 1 = 12 total recoveries in well under 5m.
		bursts := []int{2, 2, 3, 1, 1, 1, 1, 1}
		burstIdx := 0
		burstUsed := 0

		permit := f.hooks.BeforeStatementWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
			if burstIdx < len(bursts) && burstUsed < bursts[burstIdx] {
				burstUsed++
				time.Sleep(210 * time.Millisecond)
			}
			return permit(ctx, bs)
		}
		ack := f.hooks.AfterCommitWave
		f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
			burstIdx++
			burstUsed = 0
			return ack(ctx, rs)
		}

		var released []int
		f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
			released = append(released, b.Number)
			return nil
		}

		rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		r := rr.(*obRun)

		var events []int
		confirm := func(_ context.Context, event int, limit string, bs []Batch, es []Effect, confirmed int64, next int) error {
			if limit != "" {
				t.Errorf("unexpected limit %q at event %d", limit, event)
			}
			if len(bs) != 1 || es[0] != NoWrite || next != bs[0].Number+1 || confirmed != int64(len(f.receipts)) {
				t.Errorf("bad confirm evidence event=%d bs=%v es=%v confirmed=%d next=%d", event, bs, es, confirmed, next)
			}
			events = append(events, event)
			return nil
		}
		installFullPartitionStack(t, r, nil, confirm, nil)

		start := time.Now()
		out, err := r.Run(t.Context())
		elapsed := time.Since(start)
		total, totalHit, rateHit, streakHit := r.PartitionRecoveryStatsV1()
		if err != nil || out.Frozen || len(out.Pending) != 0 || out.ConfirmedRows != rows || len(f.receipts) != int(rows) {
			t.Fatalf("err=%v frozen=%t pending=%d confirmed=%d receipts=%d", err, out.Frozen, len(out.Pending), out.ConfirmedRows, len(f.receipts))
		}
		if total != 12 || totalHit || rateHit || streakHit || len(released) != 12 || len(events) != 12 {
			t.Fatalf("stats=(%d,%t,%t,%t) released=%d events=%v", total, totalHit, rateHit, streakHit, len(released), events)
		}
		if elapsed >= 5*time.Minute {
			t.Fatalf("expected all 12 recoveries within 5m, elapsed=%s", elapsed)
		}
		for i, ev := range events {
			if ev != i+1 {
				t.Fatalf("non-contiguous event numbering: %v", events)
			}
		}
		// Verify no batch number was ever duplicated across releases and commits.
		seen := make(map[int]bool, len(released)+len(f.receipts))
		for _, n := range released {
			if seen[n] {
				t.Fatalf("duplicate batch number %d", n)
			}
			seen[n] = true
		}
		for i, rc := range f.receipts {
			if seen[rc.Number] || rc.CommittedRows != int64(i+1) {
				t.Fatalf("bad receipt %+v", rc)
			}
			seen[rc.Number] = true
			if i > 0 && !obAdvances(f.req.Plan, f.receipts[i-1].Batch.Next, rc.Batch.Next) {
				t.Fatalf("cursor failed to advance at receipt %d", i)
			}
		}
		if len(seen) != 20 || out.NextNumber != 21 {
			t.Fatalf("batch accounting gap seen=%d next=%d", len(seen), out.NextNumber)
		}
	})
}

// A committed sibling settled inside drain() counts as real batch progress and
// resets the consecutive no-progress streak, even without a separate flush().
func TestOBRecoveryCommitInDrainResetsStreak(t *testing.T) {
	t.Run("every_drain_commits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.txLimitMicros = 300000
			f.maxKey = 12
			rows := int64(7)
			f.req.Remaining.Rows = &rows

			var step atomic.Int32
			var committing, aged chan struct{}
			resetBarriers := func() {
				committing = make(chan struct{})
				aged = make(chan struct{})
			}
			resetBarriers()

			f.probe = func(id int64, q string, inTx bool) error {
				if !inTx && id == 2 && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && step.Load() < 6 {
					<-committing
				}
				return nil
			}
			f.commitError = func(int64) error {
				if step.Add(1) <= 6 {
					close(committing)
					<-aged
				}
				return nil
			}
			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				if bs[0].Number <= 12 && bs[0].Number%2 == 0 {
					time.Sleep(210 * time.Millisecond)
					close(aged)
				}
				return permit(ctx, bs)
			}
			var released int
			f.hooks.ReleaseAgedBatch = func(_ context.Context, _ Batch, _ time.Duration) error {
				released++
				return nil
			}
			f.hooks.AfterCommit = func(_ context.Context, rc Receipt) error {
				f.receipts = append(f.receipts, rc)
				return nil
			}
			f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
				for _, rc := range rs {
					if err := f.hooks.AfterCommit(ctx, rc); err != nil {
						return err
					}
				}
				return nil
			}

			rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			confirm := func(_ context.Context, event int, limit string, bs []Batch, es []Effect, confirmed int64, _ int) error {
				if limit != "" || len(bs) != 2 || !slices.Equal(es, []Effect{Committed, NoWrite}) || confirmed != int64(event) {
					t.Errorf("drain %d bad evidence limit=%q es=%v confirmed=%d", event, limit, es, confirmed)
				}
				if event < 6 {
					resetBarriers()
				}
				return nil
			}
			installFullPartitionStack(t, r, nil, confirm, nil)

			out, err := r.Run(t.Context())
			total, totalHit, rateHit, streakHit := r.PartitionRecoveryStatsV1()
			if err != nil || out.Frozen || out.ConfirmedRows != 7 || released != 6 || total != 6 || totalHit || rateHit || streakHit {
				t.Fatalf("err=%v frozen=%t rows=%d released=%d stats=(%d,%t,%t,%t)", err, out.Frozen, out.ConfirmedRows, released, total, totalHit, rateHit, streakHit)
			}
		})
	})

	t.Run("commit_on_fourth_resets_then_three_more_halt", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.txLimitMicros = 300000
			f.maxKey = 12
			rows := int64(4)
			f.req.Remaining.Rows = &rows

			var drainCount atomic.Int32
			committing, aged := make(chan struct{}), make(chan struct{})
			f.probe = func(id int64, q string, inTx bool) error {
				if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
					d := drainCount.Load()
					if d == 3 {
						// Drain 4: let id=1 commit in drain while id=2 ages.
						if id == 2 {
							<-committing
						}
					} else if id == 1 {
						// Other drains: keep id=1 behind id=2 so only id=2 registers & ages.
						time.Sleep(50 * time.Millisecond)
					}
				}
				return nil
			}
			f.commitError = func(int64) error {
				close(committing)
				<-aged
				return nil
			}
			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				d := drainCount.Load()
				if d == 3 && bs[0].Number == 4 {
					// Batch 4 is id=1's commit; let it proceed fast.
					return permit(ctx, bs)
				}
				time.Sleep(210 * time.Millisecond)
				if d == 3 && bs[0].Number == 5 {
					close(aged)
				}
				return permit(ctx, bs)
			}
			f.hooks.AfterCommit = func(_ context.Context, rc Receipt) error {
				f.receipts = append(f.receipts, rc)
				return nil
			}
			f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { return nil }

			rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			var limits []string
			confirm := func(_ context.Context, event int, limit string, _ []Batch, es []Effect, confirmed int64, _ int) error {
				drainCount.Add(1)
				limits = append(limits, limit)
				if event == 4 && (limit != "" || !slices.Equal(es, []Effect{Committed, NoWrite}) || confirmed != 1) {
					t.Errorf("drain 4 should reset streak on commit: limit=%q es=%v confirmed=%d", limit, es, confirmed)
				}
				return nil
			}
			installFullPartitionStack(t, r, nil, confirm, nil)

			out, err := r.Run(t.Context())
			total, totalHit, rateHit, streakHit := r.PartitionRecoveryStatsV1()
			// Drains 1..3: no progress (streak 0->1->2->3).
			// Drain 4: batch 4 commits in drain -> streak resets to 0, restarts -> streak=1, total=4.
			// Drain 5: no progress -> restarts -> streak=2, total=5.
			// Drain 6: no progress -> restarts -> streak=3, total=6.
			// Drain 7: no progress -> streak==3 -> halts with "consecutive"!
			wantLimits := []string{"", "", "", "", "", "", "consecutive"}
			if err != ErrOBTransactionBudget || out.Reason != oak.ControlledGuardDenied || out.Phase != "guard" ||
				out.Effect != NoWrite || out.Ack != Durable || out.Frozen || len(out.Pending) != 0 ||
				out.ConfirmedRows != 1 || total != 6 || totalHit || rateHit || !streakHit || !slices.Equal(limits, wantLimits) {
				t.Fatalf("err=%v reason=%s phase=%s effect=%s ack=%s frozen=%t rows=%d stats=(%d,%t,%t,%t) limits=%v",
					err, out.Reason, out.Phase, out.Effect, out.Ack, out.Frozen, out.ConfirmedRows, total, totalHit, rateHit, streakHit, limits)
			}
		})
	})
}

// Verify consecutive circuit-breaker stop semantics both before DELETE
// (NoWrite / guard / ControlledGuardDenied / ErrOBTransactionBudget) and before
// COMMIT (RolledBack / execute / ErrOBCommitBudget), including after >8 prior
// recoveries, and verify uncertain commits never retry.
func TestOBRecoveryConsecutiveHaltSemantics(t *testing.T) {
	for _, mode := range []string{"aged_after_10", "commit_budget_after_10", "uncertain_commit"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				f.emptyPartition = "p0"
				f.txLimitMicros = 300000
				f.maxKey = 30
				rows := int64(20)
				f.req.Remaining.Rows = &rows

				// First 10 recoveries each followed by a commit; then enter persistent failure.
				var committed int
				var recoveries int
				agedThisCommit := false
				permit := f.hooks.BeforeStatementWave
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					if mode == "aged_after_10" {
						if recoveries < 10 && !agedThisCommit {
							agedThisCommit = true
							time.Sleep(210 * time.Millisecond)
						} else if committed >= 10 {
							time.Sleep(210 * time.Millisecond)
						}
					} else if mode == "commit_budget_after_10" {
						if recoveries < 10 && !agedThisCommit {
							agedThisCommit = true
							time.Sleep(210 * time.Millisecond)
						}
					}
					return permit(ctx, bs)
				}
				f.deleteResult = func(int64) (driver.Result, error) {
					if mode == "commit_budget_after_10" && committed >= 10 {
						time.Sleep(285 * time.Millisecond)
					}
					return driver.RowsAffected(1), nil
				}
				if mode == "uncertain_commit" {
					f.commitError = func(int64) error {
						return &mysql.MySQLError{Number: 6002, Message: "private commit"}
					}
				}
				ack := f.hooks.AfterCommitWave
				f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
					committed += len(rs)
					agedThisCommit = false
					return ack(ctx, rs)
				}
				f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error {
					if mode == "uncertain_commit" {
						t.Error("unexpected aged release on uncertain commit")
					}
					return nil
				}
				var commitBudgetReleases int
				var lastTerminalFlag bool
				budgetRelease := func(_ context.Context, _ Batch, stop bool) error {
					if mode == "uncertain_commit" {
						t.Error("unexpected commit-budget release on uncertain commit")
					}
					commitBudgetReleases++
					lastTerminalFlag = stop
					return nil
				}

				rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				r := rr.(*obRun)
				var lastEvent int
				var lastLimit string
				confirm := func(_ context.Context, event int, limit string, _ []Batch, _ []Effect, _ int64, _ int) error {
					if mode == "uncertain_commit" {
						t.Error("confirm must not run after uncertain commit")
					}
					lastEvent = event
					lastLimit = limit
					if limit == "" {
						recoveries++
					}
					return nil
				}
				installFullPartitionStack(t, r, budgetRelease, confirm, nil)

				out, err := r.Run(t.Context())
				total, totalHit, rateHit, streakHit := r.PartitionRecoveryStatsV1()
				switch mode {
				case "aged_after_10":
					if err != ErrOBTransactionBudget || out.Reason != oak.ControlledGuardDenied || out.Phase != "guard" ||
						out.Effect != NoWrite || out.Ack != Durable || out.Frozen || len(out.Pending) != 0 ||
						out.ConfirmedRows != 10 || out.Last == nil || out.Last.Number != 24 ||
						lastEvent != 14 || lastLimit != "consecutive" || total != 13 || totalHit || rateHit || !streakHit {
						t.Fatalf("aged halt: err=%v reason=%s phase=%s effect=%s ack=%s frozen=%t pending=%d rows=%d last=%v ev=%d lim=%q stats=(%d,%t,%t,%t)",
							err, out.Reason, out.Phase, out.Effect, out.Ack, out.Frozen, len(out.Pending), out.ConfirmedRows, out.Last, lastEvent, lastLimit, total, totalHit, rateHit, streakHit)
					}
				case "commit_budget_after_10":
					if err != ErrOBCommitBudget || out.Reason != oak.ControlledFailed || out.Phase != "execute" ||
						out.Effect != RolledBack || out.Ack != Durable || out.Frozen || len(out.Pending) != 0 ||
						out.ConfirmedRows != 10 || out.Last == nil || out.Last.Number != 24 ||
						commitBudgetReleases != 4 || !lastTerminalFlag ||
						lastEvent != 14 || lastLimit != "consecutive" || total != 13 || totalHit || rateHit || !streakHit {
						t.Fatalf("commit-budget halt: err=%v reason=%s phase=%s effect=%s ack=%s frozen=%t rows=%d releases=%d term=%t ev=%d lim=%q stats=(%d,%t,%t,%t)",
							err, out.Reason, out.Phase, out.Effect, out.Ack, out.Frozen, out.ConfirmedRows, commitBudgetReleases, lastTerminalFlag, lastEvent, lastLimit, total, totalHit, rateHit, streakHit)
					}
				case "uncertain_commit":
					if !errors.Is(err, ErrCommitUnknown) || !out.Frozen || out.Effect != Unknown ||
						len(out.Pending) != 1 || out.Pending[0].Number != 1 || f.writes.Load() != 1 ||
						lastEvent != 0 || total != 0 || streakHit {
						t.Fatalf("uncertain commit: err=%v frozen=%t effect=%s pending=%d writes=%d ev=%d stats=%d",
							err, out.Frozen, out.Effect, len(out.Pending), f.writes.Load(), lastEvent, total)
					}
				}
			})
		})
	}
}

// Resumed/takeover runs (NextNumber > 1, Confirmed > 0, valid Resume) must
// retain ReleaseAgedBatch, SetPartitionRecoveryV1, SetPartitionCoalescingV1,
// beforeBegin parking, grouping/pacing, unbounded recovery with progress, and
// clean consecutive circuit-breaker stops without resending committed batches.
func TestOBResumedRunRetainsRecoveryCoalesceAndParking(t *testing.T) {
	setupResumed := func(t *testing.T, maxKey int64) (*obFixture, OBResult) {
		t.Helper()
		f := independentFixture(t, 2)
		f.maxKey = maxKey
		stage1Limit := int64(4)
		f.req.Remaining.Rows = &stage1Limit
		out1, err := f.obRun()
		if err != nil || out1.ConfirmedRows != 4 || out1.NextNumber != 5 || len(out1.Cursors) != 2 {
			t.Fatalf("stage1 err=%v confirmed=%d next=%d cursors=%d", err, out1.ConfirmedRows, out1.NextNumber, len(out1.Cursors))
		}
		f.req.Resume = out1.Cursors
		f.req.Confirmed = out1.ConfirmedRows
		f.req.NextNumber = out1.NextNumber
		f.req.Remaining.Rows = nil
		f.receipts = nil
		f.calls = nil
		f.writes.Store(0)
		f.commits.Store(0)
		f.deleteRollbacks.Store(0)
		return f, out1
	}

	t.Run("before_begin_parking", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f, _ := setupResumed(t, 4)
			rows := int64(2)
			f.req.Remaining.Rows = &rows
			f.req.Remaining.Receipt = 5 * time.Second

			entered := make(chan struct{})
			var busy, early atomic.Bool
			var reads atomic.Int32
			f.probe = func(_ int64, q string, inTx bool) error {
				if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && reads.Add(1) == 2 {
					<-entered
				}
				if inTx && busy.Load() {
					early.Store(true)
				}
				return nil
			}
			ack := f.hooks.AfterCommitWave
			f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
				if rs[0].Number == 5 {
					busy.Store(true)
					close(entered)
					time.Sleep(3172 * time.Millisecond)
					busy.Store(false)
				}
				return ack(ctx, rs)
			}
			waits := map[string]time.Duration{}
			f.req.OnPhaseTiming = func(k string, d time.Duration) { waits[k] = max(waits[k], d) }
			f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error {
				t.Error("resumed peer should park before BEGIN, not age in tx")
				return nil
			}

			rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			installFullPartitionStack(t, r, nil, func(context.Context, int, string, []Batch, []Effect, int64, int) error {
				t.Error("unexpected recovery")
				return ErrReceipt
			}, nil)

			out, err := r.Run(t.Context())
			if early.Load() {
				t.Fatal("resumed run opened BEGIN during slow receipt")
			}
			if err != nil || out.Frozen || out.ConfirmedRows != 6 || out.NextNumber != 7 || len(f.receipts) != 2 ||
				f.receipts[0].Number != 5 || f.receipts[1].Number != 6 ||
				waits["begin_wait"] < 3*time.Second || waits["queue"] != 0 {
				t.Fatalf("err=%v confirmed=%d next=%d receipts=%v waits=%v", err, out.ConfirmedRows, out.NextNumber, f.receipts, waits)
			}
		})
	})

	t.Run("unbounded_recoveries_on_resumed_run", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f, stage1 := setupResumed(t, 20)
			f.emptyPartition = "p0"
			f.txLimitMicros = 300000
			rows := int64(10)
			f.req.Remaining.Rows = &rows

			var agedForBatch bool
			var recoveries int
			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				if recoveries < 10 && !agedForBatch {
					agedForBatch = true
					time.Sleep(210 * time.Millisecond)
				}
				return permit(ctx, bs)
			}
			ack := f.hooks.AfterCommitWave
			f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
				agedForBatch = false
				return ack(ctx, rs)
			}
			var released []int
			f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
				if b.Number < stage1.NextNumber {
					t.Errorf("released pre-resume batch %d", b.Number)
				}
				released = append(released, b.Number)
				return nil
			}

			rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			confirm := func(_ context.Context, event int, limit string, bs []Batch, es []Effect, confirmed int64, next int) error {
				recoveries++
				wantConfirmed := stage1.ConfirmedRows + int64(len(f.receipts))
				if event != recoveries || limit != "" || len(bs) != 1 || es[0] != NoWrite ||
					bs[0].Number < stage1.NextNumber || confirmed != wantConfirmed || next != bs[0].Number+1 {
					t.Errorf("bad resumed confirm event=%d limit=%q b=%d confirmed=%d/%d next=%d",
						event, limit, bs[0].Number, confirmed, wantConfirmed, next)
				}
				return nil
			}
			installFullPartitionStack(t, r, nil, confirm, nil)

			out, err := r.Run(t.Context())
			total, totalHit, rateHit, streakHit := r.PartitionRecoveryStatsV1()
			if err != nil || out.Frozen || len(out.Pending) != 0 || out.ConfirmedRows != 14 || out.Batches != 10 ||
				out.NextNumber != 25 || len(released) != 10 || total != 10 || totalHit || rateHit || streakHit {
				t.Fatalf("err=%v frozen=%t confirmed=%d batches=%d next=%d released=%d stats=(%d,%t,%t,%t)",
					err, out.Frozen, out.ConfirmedRows, out.Batches, out.NextNumber, len(released), total, totalHit, rateHit, streakHit)
			}
			if !obAdvances(f.req.Plan, stage1.Cursors["p1"], f.receipts[0].Batch.Next) {
				t.Fatal("resumed run resent a committed cursor key")
			}
		})
	})

	t.Run("consecutive_circuit_breaker_on_resumed_run", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f, stage1 := setupResumed(t, 10)
			f.emptyPartition = "p0"
			f.txLimitMicros = 300000
			rows := int64(2)
			f.req.Remaining.Rows = &rows

			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				time.Sleep(210 * time.Millisecond)
				return permit(ctx, bs)
			}
			var released []int
			f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
				released = append(released, b.Number)
				return nil
			}

			rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			var lastEvent int
			var lastLimit string
			confirm := func(_ context.Context, event int, limit string, bs []Batch, es []Effect, confirmed int64, next int) error {
				lastEvent = event
				lastLimit = limit
				if len(bs) != 1 || es[0] != NoWrite || confirmed != stage1.ConfirmedRows || next != bs[0].Number+1 {
					t.Errorf("bad confirm event=%d bs=%v confirmed=%d next=%d", event, bs, confirmed, next)
				}
				return nil
			}
			installFullPartitionStack(t, r, nil, confirm, nil)

			out, err := r.Run(t.Context())
			total, totalHit, rateHit, streakHit := r.PartitionRecoveryStatsV1()
			if err != ErrOBTransactionBudget || out.Reason != oak.ControlledGuardDenied || out.Phase != "guard" ||
				out.Effect != NoWrite || out.Ack != Durable || out.Frozen || len(out.Pending) != 0 ||
				out.ConfirmedRows != stage1.ConfirmedRows || out.Last == nil || out.Last.Number != 8 ||
				out.NextNumber != 9 || f.writes.Load() != 0 || !slices.Equal(released, []int{5, 6, 7, 8}) ||
				lastEvent != 4 || lastLimit != "consecutive" || total != 3 || totalHit || rateHit || !streakHit {
				t.Fatalf("err=%v reason=%s phase=%s effect=%s ack=%s frozen=%t confirmed=%d last=%v next=%d released=%v ev=%d lim=%q stats=(%d,%t,%t,%t)",
					err, out.Reason, out.Phase, out.Effect, out.Ack, out.Frozen, out.ConfirmedRows, out.Last, out.NextNumber, released, lastEvent, lastLimit, total, totalHit, rateHit, streakHit)
			}
		})
	})

	t.Run("commit_budget_recovery_on_resumed_run", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f, stage1 := setupResumed(t, 10)
			f.emptyPartition = "p0"
			f.txLimitMicros = 300000
			rows := int64(1)
			f.req.Remaining.Rows = &rows

			f.deleteResult = func(int64) (driver.Result, error) {
				if f.writes.Load() == 1 {
					time.Sleep(285 * time.Millisecond)
				}
				return driver.RowsAffected(1), nil
			}
			f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error {
				t.Error("unexpected aged release")
				return ErrReceipt
			}
			var released []int
			budgetRelease := func(_ context.Context, b Batch, stop bool) error {
				if stop || b.Number != stage1.NextNumber {
					t.Errorf("unexpected commit budget release b=%d stop=%t", b.Number, stop)
				}
				released = append(released, b.Number)
				return nil
			}

			rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			confirm := func(_ context.Context, event int, limit string, bs []Batch, es []Effect, confirmed int64, next int) error {
				if event != 1 || limit != "" || len(bs) != 1 || bs[0].Number != stage1.NextNumber || es[0] != RolledBack ||
					confirmed != stage1.ConfirmedRows || next != stage1.NextNumber+1 {
					t.Errorf("bad commit-budget confirm event=%d bs=%v es=%v confirmed=%d next=%d", event, bs, es, confirmed, next)
				}
				return nil
			}
			installFullPartitionStack(t, r, budgetRelease, confirm, nil)

			out, err := r.Run(t.Context())
			total, totalHit, rateHit, streakHit := r.PartitionRecoveryStatsV1()
			if err != nil || out.Frozen || out.ConfirmedRows != 5 || out.NextNumber != 7 ||
				!slices.Equal(released, []int{5}) || len(f.receipts) != 1 || f.receipts[0].Number != 6 ||
				total != 1 || totalHit || rateHit || streakHit {
				t.Fatalf("err=%v frozen=%t confirmed=%d next=%d released=%v receipts=%v stats=(%d,%t,%t,%t)",
					err, out.Frozen, out.ConfirmedRows, out.NextNumber, released, f.receipts, total, totalHit, rateHit, streakHit)
			}
			if !obAdvances(f.req.Plan, stage1.Cursors["p1"], f.receipts[0].Batch.Next) {
				t.Fatal("commit-budget retry did not advance past resumed cursor")
			}
		})
	})

	t.Run("new_bound_run_resumed_and_invalid_resume_rejected", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f, stage1 := setupResumed(t, 10)
			f.emptyPartition = "p0"
			f.txLimitMicros = 300000
			rows := int64(1)
			f.req.Remaining.Rows = &rows

			// Invalid resume state must still fail closed with ErrCursor even when
			// ReleaseAgedBatch is installed.
			badReq := f.req
			badReq.Resume = nil
			badHooks := f.hooks
			badHooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { return nil }
			if _, _, err := f.engine.NewBoundRun(t.Context(), f.conns, badReq, badHooks); !errors.Is(err, ErrCursor) {
				t.Fatalf("expected ErrCursor for invalid resume, got %v", err)
			}

			// Valid resumed NewBoundRun must accept ReleaseAgedBatch + RecoveryV1.
			var agedOnce bool
			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				if !agedOnce {
					agedOnce = true
					time.Sleep(210 * time.Millisecond)
				}
				return permit(ctx, bs)
			}
			released := 0
			f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
				if b.Number != stage1.NextNumber {
					t.Errorf("unexpected aged release batch %d", b.Number)
				}
				released++
				return nil
			}
			rr, _, err := f.engine.NewBoundRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			installFullPartitionStack(t, r, nil, func(_ context.Context, event int, limit string, bs []Batch, es []Effect, confirmed int64, next int) error {
				if event != 1 || limit != "" || len(bs) != 1 || bs[0].Number != stage1.NextNumber || es[0] != NoWrite ||
					confirmed != stage1.ConfirmedRows || next != stage1.NextNumber+1 {
					t.Errorf("bad NewBoundRun confirm event=%d limit=%q bs=%v confirmed=%d next=%d", event, limit, bs, confirmed, next)
				}
				return nil
			}, nil)

			out, err := r.Run(t.Context())
			total, totalHit, rateHit, streakHit := r.PartitionRecoveryStatsV1()
			if err != nil || out.Frozen || released != 1 || out.ConfirmedRows != 5 || out.NextNumber != 7 ||
				total != 1 || totalHit || rateHit || streakHit {
				t.Fatalf("err=%v frozen=%t released=%d confirmed=%d next=%d stats=(%d,%t,%t,%t)",
					err, out.Frozen, released, out.ConfirmedRows, out.NextNumber, total, totalHit, rateHit, streakHit)
			}
		})
	})
}

// Verify 4012/1205 lock-wait recovery lifts the fixed 8-total and lifetime
// per-partition caps when commits make progress, while preserving both the
// per-partition and runner-wide consecutive no-progress circuit breakers.
func TestOBLockWaitUnboundedWithProgressAndBreakers(t *testing.T) {
	t.Run("unbounded_4012_across_commits_and_same_partition", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.maxKey = 20
			rows := int64(12)
			f.req.Remaining.Rows = &rows
			f.hooks.RecoverDeleteTimeout = true

			var total4012 atomic.Int32
			var failedSinceCommit [3]atomic.Bool
			f.deleteResult = func(id int64) (driver.Result, error) {
				if total4012.Load() < 12 && !failedSinceCommit[id].Swap(true) {
					if total4012.Add(1) <= 12 {
						// This test isolates retries across committed progress.
						// Let all ready permits finish before returning the error.
						// TestOBMixedRecovery separately forces a permit race.
						time.Sleep(time.Millisecond)
						return nil, &mysql.MySQLError{Number: 4012}
					}
				}
				failedSinceCommit[id].Store(false)
				return driver.RowsAffected(1), nil
			}
			var released, terminal int
			f.hooks.ReleaseLockWait = func(context.Context, Batch, OBDeleteDiagnostic) error {
				released++
				return nil
			}
			f.hooks.ReleaseTerminalLockWait = func(context.Context, Batch, OBDeleteDiagnostic) error {
				terminal++
				return nil
			}
			f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { return ErrReceipt }

			rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			installFullPartitionStack(t, r, nil, func(context.Context, int, string, []Batch, []Effect, int64, int) error {
				return ErrReceipt
			}, nil)

			out, err := r.Run(t.Context())
			if err != nil || out.Frozen || len(out.Pending) != 0 || out.ConfirmedRows != rows ||
				released != 12 || terminal != 0 || r.lockWait.total != 12 || r.lockWait.streak != 0 {
				t.Fatalf("err=%v frozen=%t rows=%d released=%d terminal=%d total=%d streak=%d",
					err, out.Frozen, out.ConfirmedRows, released, terminal, r.lockWait.total, r.lockWait.streak)
			}
		})
	})

	t.Run("runner_consecutive_no_progress_4012_halts_cleanly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 4)
			f.hooks.RecoverDeleteTimeout = true

			// Let exactly one previously-unseen partition proceed immediately per
			// wave while peers sleep 50ms. Every partition hits 4012 at most once
			// (attempts < 2), proving the runner-wide consecutive no-progress
			// streak (3) halts wave 4.
			var claimMu sync.Mutex
			waveClaimed := false
			seenPart := map[string]bool{}
			f.probe = func(_ int64, q string, inTx bool) error {
				if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
					part := ""
					for _, p := range f.req.Plan.Partitions {
						if strings.Contains(q, "PARTITION (`"+p+"`)") {
							part = p
							break
						}
					}
					claimMu.Lock()
					mine := part != "" && !waveClaimed && !seenPart[part]
					if mine {
						waveClaimed = true
						seenPart[part] = true
					}
					claimMu.Unlock()
					if !mine {
						time.Sleep(50 * time.Millisecond)
					}
				}
				return nil
			}
			f.deleteResult = func(int64) (driver.Result, error) {
				return nil, &mysql.MySQLError{Number: 4012}
			}
			var released, terminal []int
			f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, _ OBDeleteDiagnostic) error {
				released = append(released, b.Number)
				claimMu.Lock()
				waveClaimed = false
				claimMu.Unlock()
				return nil
			}
			f.hooks.ReleaseTerminalLockWait = func(_ context.Context, b Batch, _ OBDeleteDiagnostic) error {
				terminal = append(terminal, b.Number)
				return nil
			}
			f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { return ErrReceipt }

			rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			installFullPartitionStack(t, r, nil, func(context.Context, int, string, []Batch, []Effect, int64, int) error {
				return ErrReceipt
			}, nil)

			out, err := r.Run(t.Context())
			for part, st := range r.lockWait.partitions {
				if st.attempts >= 2 {
					t.Fatalf("partition %s reached per-partition attempts=%d; expected runner streak breaker", part, st.attempts)
				}
			}
			if err != ErrWrite || out.Frozen || out.Effect != RolledBack || out.Ack != Durable ||
				len(out.Pending) != 0 || !slices.Equal(released, []int{1, 2, 3}) ||
				len(terminal) == 0 || terminal[0] != 4 || out.NextNumber != 4+len(terminal) ||
				r.lockWait.total != 3 || r.lockWait.streak != 3 {
				t.Fatalf("err=%v frozen=%t effect=%s ack=%s released=%v terminal=%v next=%d total=%d streak=%d",
					err, out.Frozen, out.Effect, out.Ack, released, terminal, out.NextNumber, r.lockWait.total, r.lockWait.streak)
			}
		})
	})

	t.Run("per_partition_consecutive_4012_halts_even_with_healthy_sibling", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.maxKey = 10
			f.hooks.RecoverDeleteTimeout = true

			var slotPart [3]atomic.Pointer[string]
			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				for _, b := range bs {
					part := b.Next.Partition
					slotPart[b.Writer.ConnectionID].Store(&part)
				}
				return permit(ctx, bs)
			}
			f.deleteResult = func(id int64) (driver.Result, error) {
				if p := slotPart[id].Load(); p != nil && *p == "p1" {
					// Advance virtual time only after ready permits finish.
					// This case isolates the per-partition breaker. The
					// permit race belongs to TestOBMixedRecovery.
					time.Sleep(time.Millisecond)
					return nil, &mysql.MySQLError{Number: 4012}
				}
				return driver.RowsAffected(1), nil
			}
			var released, terminal int
			f.hooks.ReleaseLockWait = func(context.Context, Batch, OBDeleteDiagnostic) error {
				released++
				return nil
			}
			f.hooks.ReleaseTerminalLockWait = func(context.Context, Batch, OBDeleteDiagnostic) error {
				terminal++
				return nil
			}
			f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { return ErrReceipt }

			rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			installFullPartitionStack(t, r, nil, func(context.Context, int, string, []Batch, []Effect, int64, int) error {
				return ErrReceipt
			}, nil)

			out, err := r.Run(t.Context())
			if err != ErrWrite || out.Frozen || out.Effect != RolledBack || out.Ack != Durable ||
				len(out.Pending) != 0 || released != 2 || terminal != 1 || out.Last == nil || out.Last.Next.Partition != "p1" {
				t.Fatalf("err=%v frozen=%t effect=%s ack=%s released=%d terminal=%d last=%v",
					err, out.Frozen, out.Effect, out.Ack, released, terminal, out.Last)
			}
		})
	})
}
