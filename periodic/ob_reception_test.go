//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func receptionRunner(t *testing.T, f *obFixture, enabled bool) *obRun {
	t.Helper()
	r := admissionRunner(t, f, nil)
	if !r.SetPartitionGroupingV1() || !r.SetPartitionCatalogSharingV1() || !r.SetPartitionBurstGroupingV1() {
		t.Fatal("grouping")
	}
	if enabled {
		if !r.SetPartitionEventReceptionV1() || r.SetPartitionEventReceptionV1() {
			t.Fatal("reception refused")
		}
	}
	return r
}

// Peer 2 already has a transaction when peer 1 starts a slow callback.
// Receiving early must not charge the same time twice or authorize peer 2.
func TestOBReceptionDuringIO(t *testing.T) {
	for _, mode := range []string{"legacy", "permit", "receipt", "denied", "lost", "panic", "stop"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				rows := int64(2)
				f.req.Remaining.Rows = &rows
				read, stop := context.WithCancel(t.Context())
				defer stop()
				f.probe = func(id int64, q string, tx bool) error {
					if tx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") {
						time.Sleep(time.Duration(id) * 10 * time.Millisecond)
					}
					return nil
				}
				f.deleteResult = func(id int64) (driver.Result, error) {
					if id == 1 && (mode == "legacy" || mode == "permit" || mode == "denied") {
						time.Sleep(500 * time.Millisecond)
					}
					return driver.RowsAffected(1), nil
				}
				busy := false
				slow := func() { busy = true; time.Sleep(200 * time.Millisecond); busy = false }
				issue, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
				f.hooks.BeforeStatementWave = func(c context.Context, bs []Batch) ([]StatementPermit, error) {
					if busy || len(bs) != 1 {
						t.Error("overlap or joined active registration")
					}
					if bs[0].Number == 1 && (mode == "legacy" || mode == "permit" || mode == "denied") {
						slow()
						if mode == "denied" {
							return nil, ErrBeforeStatement
						}
					}
					return issue(c, bs)
				}
				f.hooks.AfterCommitWave = func(c context.Context, rs []Receipt) error {
					if busy {
						t.Error("overlapping receipt")
					}
					if rs[0].Number == 1 && mode != "permit" && mode != "legacy" {
						slow()
						switch mode {
						case "lost":
							return ErrReceipt
						case "panic":
							panic("lost")
						case "stop":
							stop()
							time.Sleep(time.Millisecond)
						}
					}
					return ack(c, rs)
				}
				seen := map[string]time.Duration{}
				f.req.OnPhaseTiming = func(k string, d time.Duration) {
					if busy {
						t.Error("concurrent timing callback")
					}
					seen[k] += d
				}
				r := receptionRunner(t, f, mode != "legacy")
				out, err := r.Run(readDrainParent{t.Context(), read})
				switch mode {
				case "denied", "lost", "panic", "stop":
					want := int64(1)
					if mode == "denied" {
						want = 0
					}
					if err == nil || int64(f.writes.Load()) != want || out.NextNumber != 2 || (mode == "lost" || mode == "panic") && (!out.Frozen || len(out.Pending) != 1) || mode == "stop" && (out.ConfirmedRows != 1 || out.Frozen) {
						t.Fatal(err, out.NextNumber, out.Frozen, f.writes.Load())
					}
				default:
					t.Logf("receive=%v ready=%v total=%v", seen["queue_receive"], seen["queue_ready"], seen["queue"])
					if err != nil || out.ConfirmedRows != 2 || len(f.receipts) != 2 || seen["queue"] != 190*time.Millisecond || seen["queue_receive"]+seen["queue_ready"] != seen["queue"] {
						t.Fatal(err, out.ConfirmedRows, seen)
					}
					if (mode == "legacy") != (seen["queue_receive"] == 190*time.Millisecond) || mode != "legacy" && seen["queue_receive"] != 0 {
						t.Error("callback blocked event reception")
					}
				}
			})
		})
	}
}

// Writer 1 finishes at 20ms, writer 2 at 1570ms. A stop before the
// first completion joins both. A normal flush need not wait for writer 2.
func TestOBReceptionDrainTail(t *testing.T) {
	for _, draining := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 2)
			rows := int64(2)
			f.req.Remaining.Rows = &rows
			read, stop := context.WithCancel(t.Context())
			defer stop()
			f.probe = func(id int64, q string, tx bool) error {
				if !tx && id == 2 && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
					time.Sleep(time.Millisecond)
				}
				return nil
			}
			f.deleteResult = func(id int64) (driver.Result, error) {
				if id == 1 {
					time.Sleep(20 * time.Millisecond)
				} else {
					time.Sleep(1568 * time.Millisecond)
				}
				return driver.RowsAffected(1), nil
			}
			grant := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				if bs[0].Number == 2 {
					if draining {
						stop()
					}
					time.Sleep(time.Millisecond)
				}
				return grant(ctx, bs)
			}
			seen := map[string][]time.Duration{}
			f.req.OnPhaseTiming = func(k string, d time.Duration) { seen[k] = append(seen[k], d) }
			r := receptionRunner(t, f, true)
			out, err := r.Run(readDrainParent{t.Context(), read})
			if (draining && !errors.Is(err, context.Canceled)) || (!draining && err != nil) || out.ConfirmedRows != 2 || out.Frozen || len(f.receipts) != 2 || f.receipts[1].Number != 2 {
				t.Fatal(err, out.ConfirmedRows, out.Frozen)
			}
			normal, tail := "normal", "drain"
			want := []time.Duration{0, 0}
			if draining {
				normal, tail = tail, normal
				want[0] = 1550 * time.Millisecond
			}
			t.Logf("draining=%v wait=%v join=%v", draining, seen["receipt_wait"], seen["receipt_drain_join"])
			if !slices.Equal(seen["receipt_wait"], want) || !slices.Equal(seen["receipt_wait_"+normal], want) || !slices.Equal(seen["receipt_coordinator_"+normal], want) || len(seen["receipt_wait_"+tail]) != 0 || len(seen["receipt_order_"+normal]) != 2 || len(seen["receipt_"+normal]) == 0 || len(seen["receipt_"+tail]) != 0 || draining && !slices.Equal(seen["receipt_drain_join"], want) {
				t.Error("missing or mixed timing cohorts")
			}
		})
	}
}

// Reuse only the acknowledged slot. Its next 120ms read can run inside
// another slot's 200ms permit, but it cannot pin until the permit returns.
func TestOBReceptionRefill(t *testing.T) {
	for _, mode := range []string{"legacy", "overlap", "cancel", "lost"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				rows := int64(3)
				f.req.Remaining.Rows = &rows
				var reads atomic.Int32
				var acked, busy, early atomic.Bool
				read, stop := context.WithCancel(t.Context())
				defer stop()
				f.probe = func(id int64, q string, tx bool) error {
					if !tx && id == 1 && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && reads.Add(1) > 1 {
						if !acked.Load() {
							t.Error("reused unacknowledged slot")
						}
						time.Sleep(120 * time.Millisecond)
					}
					if tx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") {
						if id == 2 {
							time.Sleep(30 * time.Millisecond)
						}
						if id == 1 && busy.Load() {
							early.Store(true)
						}
					}
					return nil
				}
				grant, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
				f.hooks.AfterCommitWave = func(c context.Context, rs []Receipt) error {
					if rs[0].Number == 1 {
						time.Sleep(60 * time.Millisecond)
						if mode == "lost" {
							return ErrReceipt
						}
						acked.Store(true)
					}
					return ack(c, rs)
				}
				f.hooks.BeforeStatementWave = func(c context.Context, bs []Batch) ([]StatementPermit, error) {
					if bs[0].Number == 2 {
						busy.Store(true)
						if mode == "cancel" {
							time.AfterFunc(150*time.Millisecond, stop)
						}
						time.Sleep(200 * time.Millisecond)
						busy.Store(false)
					}
					return grant(c, bs)
				}
				r := receptionRunner(t, f, mode != "legacy")
				start := time.Now()
				out, err := r.Run(readDrainParent{t.Context(), read})
				elapsed := time.Since(start)
				t.Logf("elapsed=%s reads=%d confirmed=%d", elapsed, reads.Load(), out.ConfirmedRows)
				if early.Load() {
					t.Fatal("opened transaction during permit")
				}
				switch mode {
				case "lost":
					if err == nil || !out.Frozen || reads.Load() != 1 || out.ConfirmedRows != 0 || len(out.Pending) != 1 {
						t.Fatal(err, out)
					}
				case "cancel":
					if !errors.Is(err, context.Canceled) || out.Frozen || reads.Load() != 2 || out.ConfirmedRows != 2 || out.NextNumber != 3 || len(out.Pending) != 0 {
						t.Fatal(err, out)
					}
				default:
					want := 260 * time.Millisecond
					if mode == "legacy" {
						want += 120 * time.Millisecond
					}
					if err != nil || out.ConfirmedRows != 3 || out.NextNumber != 4 || len(out.Pending) != 0 || elapsed != want {
						t.Fatal(err, elapsed, want, out.ConfirmedRows)
					}
				}
			})
		})
	}
}

// A preparation completing during a permit must go through its own
// registration. A parked candidate may not start under either callback.
func TestOBReceptionPreparedAndParked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 3)
		rows := int64(3)
		f.req.Remaining.Rows = &rows
		var secondDone atomic.Bool
		f.probe = func(id int64, q string, tx bool) error {
			if !tx && id == 3 && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
				time.Sleep(40 * time.Millisecond)
			}
			if tx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") {
				if id == 3 && !secondDone.Load() {
					t.Error("early BEGIN")
				}
				time.Sleep(time.Duration(id) * 10 * time.Millisecond)
			}
			return nil
		}
		issue := f.hooks.BeforeStatementWave
		var calls []int
		f.hooks.BeforeStatementWave = func(c context.Context, bs []Batch) ([]StatementPermit, error) {
			calls = append(calls, bs[0].Number)
			time.Sleep(100 * time.Millisecond)
			if bs[0].Number == 2 {
				secondDone.Store(true)
			}
			return issue(c, bs)
		}
		r := receptionRunner(t, f, true)
		out, err := r.Run(t.Context())
		if err != nil || out.ConfirmedRows != 3 || !slices.Equal(calls, []int{1, 2, 3}) || r.SetPartitionEventReceptionV1() {
			t.Fatal(err, out.ConfirmedRows, calls)
		}
	})
}

// Writer 2 arrives during the first receipt. Even if its event was received
// immediately, a lost first acknowledgement leaves only deferred evidence.
func TestOBReceptionGap(t *testing.T) {
	for _, fail := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 2)
			rows := int64(2)
			f.req.Remaining.Rows = &rows
			f.probe = func(id int64, q string, tx bool) error {
				if id == 2 && tx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") {
					time.Sleep(time.Millisecond)
				}
				return nil
			}
			f.deleteResult = func(id int64) (driver.Result, error) {
				time.Sleep(time.Duration(id) * 10 * time.Millisecond)
				return driver.RowsAffected(1), nil
			}
			ack := f.hooks.AfterCommitWave
			audited := 0
			f.hooks.AfterCommitWave = func(c context.Context, rs []Receipt) error {
				if rs[0].Number == 1 {
					time.Sleep(100 * time.Millisecond)
					if fail {
						return ErrReceipt
					}
				}
				return ack(c, rs)
			}
			f.hooks.AfterCommit = func(c context.Context, rc Receipt) error {
				if !OBReceiptDeferred(c) || rc.Number != 2 || rc.CommittedRows != 0 || rc.Batch.Next.Number != 0 || len(rc.Batch.Next.Key) != 0 {
					t.Error("durable watermark crossed a gap")
				}
				audited++
				return nil
			}
			samples := map[string][]time.Duration{}
			f.req.OnPhaseTiming = func(k string, d time.Duration) { samples[k] = append(samples[k], d) }
			r := receptionRunner(t, f, true)
			out, err := r.Run(t.Context())
			if r.Wait(t.Context()) != nil || out.CommittedRows != 2 || !slices.Equal(samples["receipt_wait"], []time.Duration{0, 89 * time.Millisecond}) {
				t.Fatal(err, out.CommittedRows, samples)
			}
			if fail {
				if !errors.Is(err, ErrReceipt) || !out.Frozen || out.ConfirmedRows != 0 || len(out.Pending) != 2 || len(out.Cursors) != 0 || audited != 1 || len(out.Deferred) != 1 || len(samples["receipt_normal"]) != 1 || len(samples["receipt_drain"]) != 1 || !slices.Equal(samples["receipt_receive_drain"], []time.Duration{0}) || !slices.Equal(samples["receipt_wait_drain"], []time.Duration{89 * time.Millisecond}) {
					t.Fatal(err, out.Frozen, out.ConfirmedRows, samples)
				}
			} else if err != nil || out.Frozen || out.ConfirmedRows != 2 || audited != 0 || len(samples["receipt_normal"]) != 2 || len(samples["receipt_drain"]) != 0 || !slices.Equal(samples["receipt_receive_normal"], []time.Duration{0, 0}) {
				t.Fatal(err, out.Frozen, out.ConfirmedRows, samples)
			}
		})
	}
}

func TestOBReceptionStopWhileReceiving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 2)
		rows := int64(2)
		f.req.Remaining.Rows = &rows
		read, stop := context.WithCancel(t.Context())
		defer stop()
		f.deleteResult = func(id int64) (driver.Result, error) {
			time.Sleep(time.Duration(id) * 30 * time.Millisecond)
			return driver.RowsAffected(1), nil
		}
		time.AfterFunc(10*time.Millisecond, stop)
		counts := map[string]int{}
		f.req.OnPhaseTiming = func(k string, d time.Duration) { counts[k]++ }
		r := receptionRunner(t, f, true)
		out, err := r.Run(readDrainParent{t.Context(), read})
		if !errors.Is(err, context.Canceled) || out.Frozen || out.ConfirmedRows != 2 || counts["receipt_wait_normal"] != 0 || counts["receipt_wait_drain"] != 2 || counts["receipt_normal"] != 0 || counts["receipt_drain_join"] != 2 {
			t.Fatal(err, out.ConfirmedRows, counts)
		}
	})
}

// During a slow registration the other slot either fails its read (no
// transaction context), or finishes a transaction preparation started
// before the registered one. Neither belongs in the expired permit sample.
func TestOBReceptionExpiredWaveDiagnostic(t *testing.T) {
	for _, mode := range []string{"older", "read_error"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				f.txLimitMicros = 300000
				rows := int64(2)
				f.req.Remaining.Rows = &rows
				read, stop := context.WithCancel(t.Context())
				defer stop()
				f.probe = func(id int64, q string, tx bool) error {
					if !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						if id == 1 {
							time.Sleep(10 * time.Millisecond)
						} else if mode == "read_error" {
							time.Sleep(40 * time.Millisecond)
							return errors.New("candidate read failed")
						}
					}
					if tx && id == 2 && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") {
						time.Sleep(40 * time.Millisecond)
					}
					return nil
				}
				grant := f.hooks.BeforeStatementWave
				f.hooks.BeforeStatementWave = func(c context.Context, bs []Batch) ([]StatementPermit, error) {
					if len(bs) != 1 || bs[0].Number != 1 {
						t.Error("unexpected registration")
					}
					time.Sleep(210 * time.Millisecond)
					stop()
					synctest.Wait() // let the read-stop AfterFunc run before the budget check
					return grant(c, bs)
				}
				var releases []int
				f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
					releases = append(releases, b.Number)
					return nil
				}
				r := receptionRunner(t, f, true)
				hits := 0
				check := func(point, reason string, n, slot, deadlineSlot int, registered bool, m map[string]time.Duration) {
					hits++
					if point != "before_delete" || reason != "budget" || n != 1 || slot != 1 || deadlineSlot != 1 || !registered || m["age"] != 210*time.Millisecond {
						t.Errorf("wrong wave: %s %s batch=%d slot=%d deadline=%d registered=%v timings=%v", point, reason, n, slot, deadlineSlot, registered, m)
					}
				}
				if mode == "older" {
					if !r.SetPartitionDiagnosticV1(check) {
						t.Fatal("diagnostic V1")
					}
				} else if !r.SetPartitionDiagnosticV2(func(p, reason string, n, slot, deadline int, registered bool, m map[string]time.Duration, _ map[string]string) {
					check(p, reason, n, slot, deadline, registered, m)
				}) {
					t.Fatal("diagnostic V2")
				}
				out, err := r.Run(readDrainParent{t.Context(), read})
				if mode == "read_error" {
					if !errors.Is(err, ErrCandidate) || len(out.Pending) != 1 || out.Pending[0].Number != 1 || len(releases) != 0 {
						t.Fatal("read failure must preserve registration", err, len(out.Pending), releases)
					}
				} else if !errors.Is(err, context.Canceled) || out.Frozen || len(out.Pending) != 0 || !slices.Equal(releases, []int{1}) {
					t.Fatal("only the expired wave may be released", err, out.Frozen, len(out.Pending), releases)
				}
				if err == nil || hits != 1 || out.ConfirmedRows != 0 || f.writes.Load() != 0 || out.NextNumber != 2 {
					t.Fatal(err, hits, out.ConfirmedRows, out.NextNumber)
				}
			})
		})
	}
}
