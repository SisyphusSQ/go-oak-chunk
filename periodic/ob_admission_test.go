//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

// The second reader finishes while the coordinator is blocked persisting
// the first receipt. It must not start a transaction to wait for the hook.
func TestOBAdmissionBeforeBegin(t *testing.T) {
	for _, cancelWait := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 2)
			rows := int64(2)
			f.req.Remaining.Rows = &rows
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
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
			after := f.hooks.AfterCommitWave
			f.req.Remaining.Receipt = 5 * time.Second
			f.hooks.AfterCommitWave = func(c context.Context, rs []Receipt) error {
				if rs[0].Number == 1 {
					busy.Store(true)
					close(entered)
					time.Sleep(3172 * time.Millisecond)
					if cancelWait {
						cancel()
					}
					busy.Store(false)
				}
				return after(c, rs)
			}
			waits := map[string]time.Duration{}
			f.req.OnPhaseTiming = func(name string, d time.Duration) { waits[name] = max(waits[name], d) }
			f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error {
				t.Error("queued with an open transaction")
				return nil
			}
			r := admissionRunner(t, f, nil)
			out, err := r.Run(ctx)
			if early.Load() {
				t.Error("BEGIN during synchronous receipt")
			}
			if cancelWait {
				if err == nil || f.writes.Load() != 1 || len(f.receipts) != 1 {
					t.Fatalf("cancel err=%v written=%d receipts=%d", err, f.writes.Load(), len(f.receipts))
				}
				return
			}
			if err != nil || out.ConfirmedRows != 2 || len(f.receipts) != 2 || waits["begin_wait"] < 3*time.Second || waits["queue"] != 0 {
				t.Fatalf("err=%v committed=%d timings=%v", err, out.ConfirmedRows, waits)
			}
		})
	}
}

// The old path also exposes where time went. Overlap is a subset of
// queue, never a second additive wait. An earlier permit excludes our own.
func TestOBAdmissionQueueAttribution(t *testing.T) {
	for _, stage := range []string{"permit", "receipt"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				rows := int64(2)
				f.req.Remaining.Rows = &rows
				entered := make(chan struct{})
				var reads atomic.Int32
				f.probe = func(_ int64, q string, inTx bool) error {
					if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && reads.Add(1) == 2 {
						<-entered
					}
					return nil
				}
				wait := func() { close(entered); time.Sleep(300 * time.Millisecond) }
				grant, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					if stage == "permit" && bs[0].Number == 1 {
						wait()
					}
					return grant(ctx, bs)
				}
				f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
					if stage == "receipt" && rs[0].Number == 1 {
						wait()
					}
					return ack(ctx, rs)
				}
				seen := map[string]time.Duration{}
				f.req.OnPhaseTiming = func(key string, d time.Duration) { seen[key] += d }
				out, err := f.obRun()
				if err != nil || out.ConfirmedRows != 2 || seen["queue_"+stage+"_overlap"] != 300*time.Millisecond ||
					seen["queue"] != seen["queue_receive"]+seen["queue_ready"]+seen["queue_issue"] ||
					seen["queue"] != seen["queue_receipt_overlap"]+seen["queue_permit_overlap"] {
					t.Fatalf("err=%v confirmed=%d observed=%v", err, out.ConfirmedRows, seen)
				}
			})
		})
	}
}

// A budget refusal can drain slots whose reads completed during registration.
// Those slots have not consumed numbers. Neither their rate holds nor their
// reserved rows may be lost when reducing width and selecting again.
func TestOBRecoveryWithUnopenedTurns(t *testing.T) {
	t.Run("nonblocking", func(t *testing.T) { testOBUnopenedRecovery(t, false, false, false, false) })
	t.Run("grouped", func(t *testing.T) { testOBUnopenedRecovery(t, true, false, false, false) })
	t.Run("burst", func(t *testing.T) { testOBUnopenedRecovery(t, true, true, false, false) })
	t.Run("reception", func(t *testing.T) { testOBUnopenedRecovery(t, true, true, true, false) })
	t.Run("paced", func(t *testing.T) { testOBUnopenedRecovery(t, true, true, true, true) })
}

func testOBUnopenedRecovery(t *testing.T, grouped, burst, reception, paced bool) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 8)
		f.txLimitMicros = 300000
		f.req.Remaining.RowsPerSec = 2
		rows := int64(16)
		f.req.Remaining.Rows = &rows
		started := make(chan struct{})
		var reads atomic.Int32
		var checks, followers int
		f.req.OnPhaseTiming = func(k string, d time.Duration) {
			if k == "prepare_catalog" {
				checks++
			}
			if k == "catalog_wait" {
				followers++
			}
		}
		f.probe = func(_ int64, q string, inTx bool) error {
			if grouped && q == obColumnsSQL {
				time.Sleep(time.Millisecond)
			}
			if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && reads.Add(1) > 1 {
				<-started
			}
			return nil
		}
		grant := f.hooks.BeforeStatementWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
			if bs[0].Number == 1 {
				close(started)
				time.Sleep(210 * time.Millisecond)
			}
			return grant(ctx, bs)
		}
		releases := 0
		f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
			if b.Number != 1 {
				t.Errorf("unexpected release %d", b.Number)
			}
			releases++
			return nil
		}
		rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		r := rr.(*obRun)
		var hit map[string]time.Duration
		if !r.SetPartitionDiagnosticV1(func(point, reason string, batch, _, _ int, registered bool, m map[string]time.Duration) {
			if point == "before_delete" && reason == "budget" && registered && batch == 1 {
				hit = m
			}
		}) {
			t.Fatal("diagnostic hook")
		}
		confirm := func(_ context.Context, n int, stop string, bs []Batch, es []Effect, rows int64, next int) error {
			if n != 1 || stop != "" || len(bs) != 1 || bs[0].Number != 1 || es[0] != NoWrite || rows != 0 || next != 2 {
				return ErrReceipt
			}
			return nil
		}
		if !r.SetCommitBudgetRelease(func(context.Context, Batch, bool) error { return ErrReceipt }) || !r.SetPartitionCoalescingV1() ||
			!r.SetPartitionRecoveryV1(confirm, func(context.Context, []Batch) error { return ErrReceipt }) {
			t.Fatal("recovery hooks")
		}
		if grouped && (!r.SetPartitionGroupingV1() || !r.SetPartitionCatalogSharingV1() || burst && !r.SetPartitionBurstGroupingV1()) {
			t.Fatal("grouping")
		}
		if reception && !r.SetPartitionEventReceptionV1() || paced && !r.SetPartitionPacingV1() {
			t.Fatal("reception")
		}
		start := time.Now()
		out, err := r.Run(t.Context())
		// The first permit held all eight tokens. After a 210ms refusal
		// and 250ms backoff, eight more rows at 2/s take exactly 4s.
		wantElapsed := 4460 * time.Millisecond
		if grouped {
			wantElapsed += 2 * time.Millisecond
		} // two simulated catalog reads
		if elapsed := time.Since(start); elapsed != wantElapsed {
			t.Fatalf("lost or over-refunded rate holds: %s", elapsed)
		}
		if grouped && (checks != 2 || !paced && followers != 3 || paced && followers != 1) {
			t.Fatalf("recovery checks=%d followers=%d", checks, followers)
		}
		if err != nil || releases != 1 || len(out.Cursors) != 8 || out.ConfirmedRows != rows || len(f.receipts) != 16 || f.writes.Load() != 16 || out.Frozen || len(out.Pending) != 0 || out.NextNumber != 18 {
			t.Fatalf("err=%v issued=%d confirmed=%d releases=%d", err, out.NextNumber-1, out.ConfirmedRows, releases)
		}
		for _, name := range strings.Fields("beginWait queueReceive queueReady queueIssue receiptOverlap permitOverlap") {
			if _, ok := hit[name]; !ok {
				t.Errorf("missing %s", name)
			}
		}
		if hit["reserve"] != 120*time.Millisecond || hit["permit"] != 210*time.Millisecond || hit["limit"] != 300*time.Millisecond {
			t.Fatalf("incomplete budget evidence %v", hit)
		}
		for i, rc := range f.receipts {
			if rc.Number != i+2 || rc.CommittedRows != int64(i+1) {
				t.Fatal("non-contiguous receipts")
			}
		}
	})
}

func admissionRunner(t *testing.T, f *obFixture, undo func(context.Context, []Batch) error) *obRun {
	t.Helper()
	if undo == nil {
		undo = func(context.Context, []Batch) error { return ErrReceipt }
	}
	if f.hooks.ReleaseAgedBatch == nil {
		f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { return ErrReceipt }
	}
	rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	r := rr.(*obRun)
	if !r.SetCommitBudgetRelease(func(context.Context, Batch, bool) error { return ErrReceipt }) ||
		!r.SetPartitionCoalescingV1() ||
		!r.SetPartitionRecoveryV1(func(context.Context, int, string, []Batch, []Effect, int64, int) error { return ErrReceipt }, undo) {
		t.Fatal("recovery hooks")
	}
	return r
}

// The first receipt occupies t=20..50ms. During it writer 3 completes
// preparation and reader 4 parks. Writer 2 finishes either during that
// receipt (already collected) or during permit 3 (still in events).
func TestOBAdmissionAlreadyPendingReceipt(t *testing.T) {
	for _, mode := range []string{"permit", "coalesced", "lost", "deadline", "read_stop", "prepare_failure"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 4)
				rows := int64(4)
				f.req.Remaining.Rows = &rows
				f.req.Remaining.Receipt = 5 * time.Second
				var acknowledged, opened, early atomic.Bool
				f.probe = func(id int64, q string, inTx bool) error {
					if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						time.Sleep([...]time.Duration{0, 0, 5, 10, 35}[id] * time.Millisecond)
					}
					if inTx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") {
						switch id {
						case 3:
							time.Sleep(20 * time.Millisecond)
						case 4:
							opened.Store(true)
							if !acknowledged.Load() {
								early.Store(true)
							}
							if mode == "prepare_failure" {
								return ErrIdentity
							}
						}
					}
					return nil
				}
				f.deleteResult = func(id int64) (driver.Result, error) {
					if id == 1 {
						time.Sleep(20 * time.Millisecond)
					}
					if id == 2 {
						if mode == "coalesced" {
							time.Sleep(35 * time.Millisecond)
						} else {
							time.Sleep(65 * time.Millisecond)
						}
					}
					return driver.RowsAffected(1), nil
				}
				grant, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
				// A lost second receipt must leave the third commit audit-only.
				if mode == "lost" {
					f.hooks.AfterCommit = func(ctx context.Context, rc Receipt) error {
						if !OBReceiptDeferred(ctx) || rc.Number != 3 || rc.CommittedRows != 1 || rc.Batch.Next.Number != 0 {
							t.Error("advanced across receipt gap")
						}
						return nil
					}
				}
				registered := false
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					if bs[0].Number == 3 {
						registered = true
						time.Sleep(50 * time.Millisecond)
					}
					return grant(ctx, bs)
				}
				read, stop := context.WithCancel(t.Context())
				defer stop()
				f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
					switch rs[0].Number {
					case 1:
						time.Sleep(30 * time.Millisecond)
					case 2:
						if mode == "read_stop" {
							stop()
						}
						time.Sleep(3172 * time.Millisecond)
						if mode == "lost" {
							return ErrReceipt
						}
						acknowledged.Store(true)
					}
					return ack(ctx, rs)
				}
				calls := map[string]int{}
				var longest, permitOverlap time.Duration
				f.req.OnPhaseTiming = func(k string, d time.Duration) {
					calls[k]++
					if k == "receipt_permit_overlap" {
						permitOverlap += d
					}
					if k == "begin_wait" {
						longest = max(longest, d)
					}
				}
				r := admissionRunner(t, f, nil)
				if mode == "deadline" && !r.SetPartitionDrainDeadlineV1(time.Now().Add(time.Second)) {
					t.Fatal("deadline")
				}
				out, err := r.Run(readDrainParent{t.Context(), read})
				if mode == "permit" && permitOverlap != 30*time.Millisecond {
					t.Fatalf("writer 2 completed at 70ms during permit 3 (50-100ms), got %s", permitOverlap)
				}
				if early.Load() || !registered || calls["candidate"] != 4 {
					t.Fatalf("early BEGIN=%t registered=%t calls=%v err=%v", early.Load(), registered, calls, err)
				}
				switch mode {
				case "lost":
					if err == nil || !out.Frozen || opened.Load() || len(out.Pending) != 2 || len(out.Deferred) != 1 || out.ConfirmedRows != 1 {
						t.Fatalf("lost receipt err=%v frozen=%t pending=%d", err, out.Frozen, len(out.Pending))
					}
				case "deadline", "read_stop":
					if opened.Load() || (mode == "deadline" && (err != nil || out.Phase != "ob_time_budget")) || (mode == "read_stop" && err == nil) || out.Frozen || out.ConfirmedRows != 3 || out.NextNumber != 4 {
						t.Fatalf("drain err=%v phase=%s rows=%d next=%d", err, out.Phase, out.ConfirmedRows, out.NextNumber)
					}
				case "prepare_failure":
					if err == nil || !opened.Load() || calls["begin_wait"] != 4 || longest < 3*time.Second || f.writes.Load() != 3 {
						t.Fatalf("failed prepare err=%v calls=%v wait=%s", err, calls, longest)
					}
				default:
					if err != nil || !opened.Load() || longest < 3*time.Second || out.ConfirmedRows != 4 || len(f.receipts) != 4 || f.writes.Load() != 4 {
						t.Fatalf("err=%v confirmed=%d wait=%s", err, out.ConfirmedRows, longest)
					}
				}
			})
		})
	}
}

// Writer 2 rolls back while BeforeBatch holds a provisional number for
// writer 3. Reader 4 finished during receipt 1 and must be reselected.
func TestOBAdmissionLockWaitDuringTentative(t *testing.T) {
	for _, code := range []uint16{1205, 4012} {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 4)
			rows := int64(4)
			f.req.Remaining.Rows = &rows
			var reads, pins [5]atomic.Int32
			f.probe = func(id int64, q string, inTx bool) error {
				if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && reads[id].Add(1) == 1 {
					time.Sleep([...]time.Duration{0, 0, 5, 10, 35}[id] * time.Millisecond)
				}
				if inTx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") && pins[id].Add(1) == 1 && id == 3 {
					time.Sleep(20 * time.Millisecond)
				}
				return nil
			}
			var failed atomic.Bool
			f.deleteResult = func(id int64) (driver.Result, error) {
				if id == 1 {
					time.Sleep(20 * time.Millisecond)
				}
				if id == 2 && !failed.Swap(true) {
					time.Sleep(65 * time.Millisecond)
					return nil, &mysql.MySQLError{Number: code}
				}
				return driver.RowsAffected(1), nil
			}
			ack := f.hooks.AfterCommitWave
			f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
				if rs[0].Number == 1 {
					time.Sleep(30 * time.Millisecond)
				}
				return ack(ctx, rs)
			}
			undone, released := false, false
			f.hooks.BeforeBatch = func(_ context.Context, b Batch) error {
				if b.Number == 3 && !undone {
					time.Sleep(50 * time.Millisecond)
				}
				return nil
			}
			undo := func(_ context.Context, bs []Batch) error {
				if undone || len(bs) != 1 || bs[0].Number != 3 || reads[4].Load() != 1 || pins[4].Load() != 0 {
					return ErrReceipt
				}
				undone = true
				return nil
			}
			f.hooks.RecoverDeleteTimeout = true
			f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
				if !undone || released || d.ErrorNumber != code || b.Number != 2 || f.deleteRollbacks.Load() != 1 {
					return ErrReceipt
				}
				released = true
				return nil
			}
			r := admissionRunner(t, f, undo)
			out, err := r.Run(t.Context())
			if err != nil || !released || out.Frozen || out.NextNumber != 6 || len(out.Pending) != 0 || out.ConfirmedRows != 4 || len(f.receipts) != 4 || f.receipts[1].Number != 3 || f.writes.Load() != 5 || r.recovery.total != 0 || r.lockWait.total != 1 {
				t.Fatalf("code=%d err=%v undone=%t released=%t next=%d confirmed=%d", code, err, undone, released, out.NextNumber, out.ConfirmedRows)
			}
		})
	}
}

func TestOBAdmissionCombinedOverlap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 3)
		rows := int64(3)
		f.req.Remaining.Rows = &rows
		f.probe = func(id int64, q string, inTx bool) error {
			if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
				time.Sleep((time.Duration(id) - 1) * 5 * time.Millisecond)
			}
			return nil
		}
		f.deleteResult = func(id int64) (driver.Result, error) {
			if id == 1 {
				time.Sleep(20 * time.Millisecond)
			}
			return driver.RowsAffected(1), nil
		}
		grant, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
			if bs[0].Number == 2 {
				time.Sleep(30 * time.Millisecond)
			}
			return grant(ctx, bs)
		}
		f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
			if rs[0].Number == 1 {
				time.Sleep(20 * time.Millisecond)
			}
			return ack(ctx, rs)
		}
		seen := map[string]time.Duration{}
		f.req.OnPhaseTiming = func(k string, d time.Duration) { seen[k] += d }
		out, err := f.obRun()
		if err != nil || out.ConfirmedRows != 3 || seen["queue_permit_overlap"] != 25*time.Millisecond || seen["queue_receipt_overlap"] != 20*time.Millisecond || seen["queue"] != 45*time.Millisecond {
			t.Fatalf("err=%v confirmed=%d timings=%v", err, out.ConfirmedRows, seen)
		}
	})
}
