//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestOBSlowCallbacks(t *testing.T) {
	for _, mode := range []string{"baseline", "group", "cancel", "slow", "lost", "drain"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 3)
				rows := int64(3)
				f.req.Remaining.Rows = &rows
				entered := make(chan struct{})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				f.probe = func(id int64, q string, inTx bool) error {
					if id != 1 && !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						<-entered
					}
					if inTx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") {
						if id == 2 {
							time.Sleep(5 * time.Millisecond)
						}
						if id == 3 {
							if mode == "cancel" {
								time.Sleep(6 * time.Millisecond)
								cancel()
							}
							if mode == "slow" {
								time.Sleep(250 * time.Millisecond)
							}
							time.Sleep(8 * time.Millisecond)
						}
					}
					return nil
				}
				// First permit is slow. The next two prepares finish 3ms apart.
				// Both are already launched, while reader 1's write is still outstanding.
				permits, receipts := 0, 0
				issue, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
				f.hooks.BeforeStatementWave = func(c context.Context, b []Batch) ([]StatementPermit, error) {
					permits++
					if permits == 1 {
						close(entered)
					}
					time.Sleep(234 * time.Millisecond)
					return issue(c, b)
				}
				f.deleteResult = func(id int64) (driver.Result, error) {
					if id == 1 {
						time.Sleep(350 * time.Millisecond)
					}
					return driver.RowsAffected(1), nil
				}
				f.hooks.AfterCommitWave = func(c context.Context, b []Receipt) error {
					receipts++
					time.Sleep(165 * time.Millisecond)
					if mode == "lost" {
						return ErrReceipt
					}
					return ack(c, b)
				}
				seen := map[string]time.Duration{}
				f.req.OnPhaseTiming = func(k string, d time.Duration) { seen[k] = max(seen[k], d) }
				r := admissionRunner(t, f, nil)
				if mode != "baseline" {
					if !r.SetPartitionGroupingV1() || r.SetPartitionGroupingV1() {
						t.Fatal("grouping")
					}
				}
				if mode == "drain" && !r.SetPartitionDrainDeadlineV1(time.Now().Add(240*time.Millisecond)) {
					t.Fatal("deadline")
				}
				start := time.Now()
				out, err := r.Run(ctx)
				t.Logf("permits=%d receipts=%d maxQueue=%s elapsed=%s rows=%d", permits, receipts, seen["queue"], time.Since(start), out.ConfirmedRows)
				switch mode {
				case "baseline":
					if err != nil || permits != 3 || seen["queue"] < 230*time.Millisecond {
						t.Fatal(err, seen)
					}
				case "cancel":
					if err == nil || permits != 1 || f.writes.Load() > 1 {
						t.Fatal(err, permits)
					}
				case "drain":
					if err != nil || out.Phase != "ob_time_budget" || permits != 1 || out.ConfirmedRows != 1 {
						t.Fatal(err, out.Phase, permits)
					}
				case "lost":
					if err == nil || !out.Frozen || out.ConfirmedRows != 0 || receipts != 1 {
						t.Fatal(err, out.Frozen, receipts)
					}
				case "slow":
					if err != nil || permits != 3 || seen["permit_group_wait"] > 5*time.Millisecond {
						t.Fatal(err, seen)
					}
				default:
					if err != nil || out.ConfirmedRows != 3 || permits != 2 || seen["queue"] > 5*time.Millisecond || seen["permit_group_wait"] != 3*time.Millisecond || len(out.Pending) != 0 {
						t.Fatal(err, seen)
					}
				}
			})
		})
	}
}

func TestOBReceiptGrouping(t *testing.T) {
	for _, mode := range []string{"baseline", "group", "gap", "late_gap", "unknown", "slow", "error"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				width := 3
				if mode == "late_gap" {
					width = 4
				}
				f := independentFixture(t, width)
				rows := int64(width)
				f.req.Remaining.Rows = &rows
				f.probe = func(id int64, q string, inTx bool) error {
					if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						time.Sleep(time.Duration(id) * time.Millisecond)
					}
					return nil
				}
				f.deleteResult = func(id int64) (driver.Result, error) {
					d := [...]time.Duration{0, 10, 200, 202, 201}[id]
					// Writer 4 completes at 205ms inside the 202..207ms wait for
					// writer 3. Only receipt 2 can be settled before the gap closes.
					if (mode == "slow" || mode == "late_gap") && id == 3 {
						d += 100
					}
					if mode == "gap" && id == 3 {
						d = 190
					}
					time.Sleep(d * time.Millisecond)
					return driver.RowsAffected(1), nil
				}
				if mode == "unknown" {
					f.commitError = func(id int64) error {
						if id == 3 {
							return errors.New("lost commit response")
						}
						return nil
					}
				}
				calls := 0
				ack := f.hooks.AfterCommitWave
				f.hooks.AfterCommitWave = func(c context.Context, b []Receipt) error {
					calls++
					if mode == "late_gap" && calls == 2 && (len(b) != 1 || b[0].Number != 2) {
						t.Fatal("crossed pending third batch", len(b))
					}
					for i, rc := range b {
						if rc.Number != len(f.receipts)+i+1 {
							t.Fatal("gap", rc.Number)
						}
					}
					time.Sleep(165 * time.Millisecond)
					if mode == "error" && calls == 2 {
						return ErrReceipt
					}
					return ack(c, b)
				}
				var joined time.Duration
				durations := map[string][]time.Duration{}
				f.req.OnPhaseTiming = func(k string, d time.Duration) {
					durations[k] = append(durations[k], d)
					if k == "receipt_group_wait" {
						joined += d
					}
				}
				r := admissionRunner(t, f, nil)
				if mode != "baseline" && !r.SetPartitionGroupingV1() {
					t.Fatal("missing grouping")
				}
				start := time.Now()
				out, err := r.Run(t.Context())
				t.Logf("receipts=%d joined=%s elapsed=%s", calls, joined, time.Since(start))
				if mode == "late_gap" {
					for _, k := range []string{"receipt_wait", "receipt_order", "receipt_coordinator", "receipt_previous_overlap", "receipt_permit_overlap"} {
						if len(durations[k]) != width {
							t.Fatal(k, durations[k])
						}
					}
					for i, wait := range durations["receipt_wait"] {
						if wait != durations["receipt_order"][i]+durations["receipt_coordinator"][i] {
							t.Fatal("receipt split", i)
						}
					}
					if durations["receipt_order"][3] != 100*time.Millisecond || durations["receipt_coordinator"][3] != 65*time.Millisecond || durations["receipt_previous_overlap"][3] != 65*time.Millisecond || durations["receipt_permit_overlap"][3] != 0 {
						t.Fatal("gap attribution", durations)
					}
				}
				if mode == "unknown" {
					if !errors.Is(err, ErrCommitUnknown) || !out.Frozen || out.ConfirmedRows != 2 || len(out.Pending) != 1 || out.Dispositions[3].Effect != Unknown || joined != 3*time.Millisecond || f.writes.Load() != 3 {
						t.Fatal(err, out.Frozen, out.ConfirmedRows, len(out.Pending), out.Dispositions[3].Effect, joined, f.writes.Load())
					}
					return
				}
				if mode == "error" {
					if err == nil || !out.Frozen || out.ConfirmedRows != 1 || len(f.receipts) != 1 || len(out.Pending) != 2 {
						t.Fatal(err, out.Frozen, out.ConfirmedRows, len(out.Pending))
					}
					return
				}
				want := map[string]time.Duration{"late_gap": 3 * time.Millisecond, "group": 3 * time.Millisecond, "slow": 5 * time.Millisecond}[mode]
				if err != nil || out.ConfirmedRows != rows || len(out.Pending) > 0 || joined != want || calls != map[string]int{"baseline": 3, "group": 2, "slow": 3, "gap": 2, "late_gap": 3}[mode] {
					t.Fatal(err, joined, calls)
				}
			})
		})
	}
}

func TestOBPrepareSteps(t *testing.T) {
	for _, mode := range []string{"cold", "fail", "warm", "catalog"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				rows := int64(1)
				f.req.Remaining.Rows = &rows
				f.probe = func(_ int64, q string, inTx bool) error {
					if inTx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") {
						time.Sleep(11 * time.Millisecond)
						if mode == "fail" {
							return ErrIdentity
						}
					}
					if inTx && q == obLimitsSQL {
						time.Sleep(17 * time.Millisecond)
					}
					if inTx && q == obPlanSafetyQuery {
						time.Sleep(23 * time.Millisecond)
					}
					if !inTx && q == obPlanSafetyQuery && mode == "catalog" {
						time.Sleep(370 * time.Millisecond)
					}
					return nil
				}
				seen := map[string]time.Duration{}
				f.req.OnPhaseTiming = func(k string, d time.Duration) { seen[k] += d }
				r := admissionRunner(t, f, nil)
				if mode == "warm" {
					r.markBackendSafetyVerified(1)
					r.rememberLimit(3 * time.Second)
					r.catalogCheckedAt = time.Now()
				}
				out, err := r.Run(t.Context())
				if seen["prepare_pin"] != 11*time.Millisecond {
					t.Fatal(err, seen)
				}
				if mode == "fail" {
					if _, ok := seen["prepare_binding"]; ok || err == nil || f.writes.Load() != 0 {
						t.Fatal(err, seen)
					}
					return
				}
				if err != nil || out.ConfirmedRows != 1 {
					t.Fatal(err, seen)
				}
				if mode == "warm" {
					if _, ok := seen["prepare_safety"]; ok {
						t.Fatal("cache hit counted as safety check", seen)
					}
				} else if seen["prepare_session"] != 17*time.Millisecond || seen["prepare_safety"] != 23*time.Millisecond {
					t.Fatal(seen)
				}
				if mode == "catalog" && seen["prepare_catalog"] < 370*time.Millisecond {
					t.Fatal(seen)
				}
				var total time.Duration
				for _, name := range prepareNames {
					total += seen[name]
				}
				if total != seen["prepare"] {
					t.Fatal(total, seen)
				}
			})
		})
	}
}

// A catalog query begun alongside the first writer returns during its
// registration. The other slot must remain transaction-free until release.
func TestOBCatalogHandoff(t *testing.T) {
	for _, mode := range []string{"permit", "cancel", "expiry", "fail", "expiry_fail"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				if strings.HasPrefix(mode, "expiry") {
					f.req.CatalogRecheckInterval = 100 * time.Millisecond
				}
				rows := int64(2)
				f.req.Remaining.Rows = &rows
				started := make(chan struct{})
				done := make(chan struct{})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				catalog, opened := 0, false
				reading := false
				f.probe = func(id int64, q string, tx bool) error {
					if id == 1 && !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						<-started
					}
					if id == 2 && !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						reading = true
					}
					if id == 2 && reading && !tx && q == obPlanSafetyQuery {
						catalog++
						if catalog == 1 {
							close(started)
							time.Sleep(50 * time.Millisecond)
						}
						if mode == "fail" || mode == "expiry_fail" && catalog == 2 {
							return ErrStructure
						}
					}
					if id == 2 && reading && tx && !opened {
						opened = true
						select {
						case <-done:
						default:
							t.Error("BEGIN behind registration")
						}
					}
					return nil
				}
				issue := f.hooks.BeforeStatementWave
				f.hooks.BeforeStatementWave = func(c context.Context, b []Batch) ([]StatementPermit, error) {
					if b[0].Number == 1 {
						time.Sleep(234 * time.Millisecond)
						close(done)
						if mode == "cancel" {
							cancel()
						}
					}
					return issue(c, b)
				}
				var observed, wait time.Duration
				waits := 0
				f.req.OnPhaseTiming = func(k string, d time.Duration) {
					if k == "prepare_catalog" {
						observed += d
					}
					if k == "begin_wait" {
						waits++
						wait = max(wait, d)
					}
				}
				r := admissionRunner(t, f, nil)
				if !r.SetPartitionGroupingV1() {
					t.Fatal("grouping")
				}
				out, err := r.Run(ctx)
				if observed != 50*time.Millisecond {
					t.Fatal(observed)
				}
				if mode == "fail" || mode == "expiry_fail" {
					if !errors.Is(err, ErrStructure) || out.StructureStage != "ob_init_safety" || opened || waits != 2 || catalog != map[string]int{"fail": 1, "expiry_fail": 2}[mode] || mode == "expiry_fail" && wait < 184*time.Millisecond {
						t.Fatal(err, out.StructureStage, opened, waits, catalog, wait)
					}
					return
				}
				if mode == "cancel" {
					if err == nil || opened {
						t.Fatal(err, opened)
					}
					return
				}
				if err != nil || !opened || out.ConfirmedRows != 2 || wait < 184*time.Millisecond || catalog != map[string]int{"permit": 1, "expiry": 2}[mode] {
					t.Fatal(err, opened, out.ConfirmedRows, wait, catalog)
				}
			})
		})
	}
}

func TestOBGroupingBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		now := time.Now()
		r := &obRun{grouping: true, txLimit: time.Second, now: time.Now}
		r.req.Window.Unlimited = true
		r.req.Remaining.Statement = time.Second
		ready := &obTurn{preparedAt: now, op: ctx, obJob: obJob{txLimit: time.Second, writeCtx: ctx, beginRequested: now.Add(-300 * time.Millisecond)}}
		p := &obPipeline{obRun: r, ready: []*obTurn{ready}, running: 1, preparing: 1, readCtx: ctx, lastPermit: obIOInterval{now.Add(-234 * time.Millisecond), now}}
		p.groupPeers(ctx, false)
		if time.Now() != now {
			t.Fatal("spent reserve on grouping")
		}
		ready.beginRequested = now
		p.lastPermit.start = now.Add(-time.Millisecond)
		p.groupPeers(ctx, false)
		if time.Now() != now {
			t.Fatal("wait on fast metadata")
		}
		p.lastPermit.start = now.Add(-80 * time.Millisecond)
		p.groupPeers(ctx, false)
		if time.Since(now) != 2500*time.Microsecond {
			t.Fatal("wrong adaptive window")
		}
		p.groupPeers(ctx, false)
		if time.Since(now) != 2500*time.Microsecond {
			t.Fatal("reset grace period")
		}
	})
}

// Writer 1 passes the cache just before expiration. While its permit is
// being registered, writer 2 finishes a catalog refresh and reader 3
// becomes ready. They receive the same grant after registration.
func TestOBCatalogSharing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 3)
		rows := int64(3)
		f.req.Remaining.Rows = &rows
		f.probe = func(id int64, q string, tx bool) error {
			if !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
				time.Sleep([...]time.Duration{0, 0, 3, 60}[id] * time.Millisecond)
			}
			if id == 1 && tx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") {
				time.Sleep(15 * time.Millisecond)
			}
			if id == 2 && !tx && q == obPlanSafetyQuery {
				time.Sleep(50 * time.Millisecond)
			}
			return nil
		}
		// Keep the first write in flight so its completion cannot close the grace period.
		f.deleteResult = func(id int64) (driver.Result, error) {
			if id == 1 {
				time.Sleep(350 * time.Millisecond)
			}
			return driver.RowsAffected(1), nil
		}
		calls, checks := 0, 0
		issue := f.hooks.BeforeStatementWave
		f.hooks.BeforeStatementWave = func(c context.Context, b []Batch) ([]StatementPermit, error) {
			calls++
			time.Sleep(234 * time.Millisecond)
			return issue(c, b)
		}
		f.req.OnPhaseTiming = func(k string, d time.Duration) {
			if k == "prepare_catalog" {
				checks++
			}
		}
		r := admissionRunner(t, f, nil)
		if !r.SetPartitionGroupingV1() {
			t.Fatal("grouping")
		}
		r.catalogCheckedAt = time.Now().Add(time.Millisecond - f.req.CatalogRecheckInterval)
		out, err := r.Run(t.Context())
		if err != nil || out.ConfirmedRows != 3 || checks != 1 || calls != 2 {
			t.Fatalf("error=%v rows=%d checks=%d calls=%d", err, out.ConfirmedRows, checks, calls)
		}
	})
}
