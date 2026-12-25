//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestOBPacingColdBurst(t *testing.T) {
	for _, mode := range []string{"legacy", "paced", "cancel", "identity"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 8)
				rows := int64(8)
				f.req.Remaining.Rows = &rows
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var active, total, peak atomic.Int32
				f.probe = func(_ int64, q string, tx bool) error {
					if tx && q == obTableIDSQL {
						n := active.Add(1)
						defer active.Add(-1)
						for old := peak.Load(); old < n && !peak.CompareAndSwap(old, n); old = peak.Load() {
						}
						seq := total.Add(1)
						if seq == 1 && mode == "cancel" {
							// Cancel while both checks are still in flight.
							time.Sleep(20 * time.Millisecond)
							cancel()
						}
						time.Sleep(40 * time.Millisecond)
						if mode == "identity" {
							return ErrIdentity
						}
					}
					return nil
				}
				f.deleteResult = func(int64) (driver.Result, error) {
					time.Sleep(250 * time.Millisecond)
					return driver.RowsAffected(1), nil
				}
				counts := map[string]int{}
				f.req.OnPhaseTiming = func(k string, _ time.Duration) { counts[k]++ }
				if mode == "paced" {
					// Checks in a pair finish at the same virtual instant. Give
					// registration a nonzero duration so both publish their
					// completion before a DELETE can overlap the next pair.
					issue := f.hooks.BeforeStatementWave
					f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
						time.Sleep(time.Millisecond)
						return issue(ctx, bs)
					}
				}
				if mode == "cancel" || mode == "identity" {
					f.hooks.BeforeStatementWave = func(context.Context, []Batch) ([]StatementPermit, error) {
						t.Error("registered after failed check")
						return nil, ErrBeforeStatement
					}
				}
				r := receptionRunner(t, f, true)
				if mode != "legacy" && (!r.SetPartitionPacingV1() || r.SetPartitionPacingV1()) {
					t.Fatal("install")
				}
				out, err := r.Run(ctx)
				if active.Load() != 0 || r.SetPartitionPacingV1() {
					t.Fatal("leaked check or late install")
				}
				if mode == "legacy" {
					if err != nil || peak.Load() != 8 || counts["delete_with_table"] != 0 {
						t.Fatal(peak.Load(), err, counts)
					}
					return
				}
				if peak.Load() != 2 {
					t.Fatal(peak.Load())
				}
				if mode != "paced" {
					// Drain assigns diagnostic numbers to the two failed checks only.
					// None of the six parked turns may reach a hook or get a number.
					if err == nil || total.Load() != 2 || f.writes.Load() != 0 || out.NextNumber != 3 || len(f.receipts) != 0 {
						t.Fatal(err, total.Load(), f.writes.Load(), out.NextNumber)
					}
					return
				}
				if err != nil || out.ConfirmedRows != rows || total.Load() != 8 || counts["prepare_table_parallel"] != 8 || counts["delete_with_table"] != 6 || counts["delete_without_table"] != 2 || counts["delete_active_1"] != 1 || counts["delete_active_2_4"] != 3 || counts["delete_active_5_plus"] != 4 {
					t.Fatal(err, out.ConfirmedRows, total.Load(), counts)
				}
			})
		})
	}
}

func TestOBPacingLedgerSkew(t *testing.T) {
	for _, paced := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 2)
			rows := int64(2)
			f.req.Remaining.Rows = &rows
			f.probe = func(id int64, q string, tx bool) error {
				if tx && q == obTableIDSQL {
					time.Sleep(time.Duration(id) * 10 * time.Millisecond)
				}
				return nil
			}
			f.deleteResult = func(id int64) (driver.Result, error) {
				time.Sleep(time.Duration(id) * 10 * time.Millisecond)
				return driver.RowsAffected(1), nil
			}
			issue, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
			permit, receipt := 0, 0
			f.hooks.BeforeStatementWave = func(c context.Context, b []Batch) ([]StatementPermit, error) {
				permit++
				time.Sleep(180 * time.Millisecond)
				return issue(c, b)
			}
			f.hooks.AfterCommitWave = func(c context.Context, b []Receipt) error {
				receipt++
				time.Sleep(130 * time.Millisecond)
				return ack(c, b)
			}
			var queue time.Duration
			f.req.OnPhaseTiming = func(k string, d time.Duration) {
				if k == "queue" {
					queue = max(queue, d)
				}
			}
			r := receptionRunner(t, f, true)
			if paced && !r.SetPartitionPacingV1() {
				t.Fatal("install")
			}
			start := time.Now()
			out, err := r.Run(t.Context())
			t.Logf("paced=%v calls=%d/%d maxQueue=%s elapsed=%s", paced, permit, receipt, queue, time.Since(start))
			if err != nil || out.ConfirmedRows != 2 || len(f.receipts) != 2 || f.receipts[0].Number != 1 || f.receipts[1].Number != 2 {
				t.Fatal(err, out.ConfirmedRows)
			}
			if paced && (permit != 1 || receipt != 1 || queue != 10*time.Millisecond) || !paced && (permit != 2 || queue != 170*time.Millisecond) {
				t.Fatal(permit, receipt, queue)
			}
		})
	}
}

// Both slots are warm at the next grant. The proxy changes the actual
// backend between transactions, so both writers must prove table identity
// again before the second registration.
func TestOBPacingWarmPredictionRotatedProxy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 2)
		rows := int64(4)
		f.req.Remaining.Rows = &rows
		var checks atomic.Int32
		f.probe = func(id int64, q string, tx bool) error {
			if tx && q == obTableIDSQL {
				checks.Add(1)
				time.Sleep(time.Duration(id) * time.Millisecond)
			}
			return nil
		}
		f.deleteResult = func(id int64) (driver.Result, error) {
			time.Sleep(time.Duration(id) * time.Millisecond)
			return driver.RowsAffected(1), nil
		}
		issue, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
		f.hooks.BeforeStatementWave = func(c context.Context, bs []Batch) ([]StatementPermit, error) {
			for _, b := range bs {
				if b.Number > 2 && (b.Writer.OBRoute.Backend < 11 || checks.Load() != 4) {
					t.Error("rotated backend admitted without a fresh check")
				}
			}
			return issue(c, bs)
		}
		f.hooks.AfterCommitWave = func(c context.Context, rs []Receipt) error {
			if rs[0].Number == 1 {
				if len(rs) != 2 {
					t.Error("expected both first receipts")
					return ErrReceipt
				}
				f.fault = "switch"
			}
			return ack(c, rs)
		}
		var misses int
		f.req.OnPhaseTiming = func(k string, _ time.Duration) {
			if k == "prepare_table_miss" {
				misses++
			}
		}
		r := receptionRunner(t, f, true)
		if !r.SetPartitionPacingV1() {
			t.Fatal("install")
		}
		out, err := r.Run(t.Context())
		if err != nil || out.ConfirmedRows != 4 || misses != 4 || checks.Load() != 4 {
			t.Fatal(err, out.StructureStage, out.ConfirmedRows, misses, checks.Load())
		}
	})
}
