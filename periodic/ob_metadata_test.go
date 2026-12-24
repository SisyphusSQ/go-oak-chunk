//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

func TestOBSharedCatalog(t *testing.T) {
	for _, mode := range []string{"cold", "expired", "failure", "cancel", "disabled", "swap", "marker"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 8)
				rows := int64(8)
				f.req.Remaining.Rows = &rows
				if mode == "expired" {
					f.req.CatalogRecheckInterval = 80 * time.Millisecond
				}
				if mode == "disabled" {
					f.req.CatalogRecheckInterval = 0
				}
				var waits int
				f.req.OnPhaseTiming = func(k string, d time.Duration) {
					if k == "catalog_wait" && d == 100*time.Millisecond {
						waits++
					}
				}
				r := admissionRunner(t, f, nil)
				if r.SetPartitionCatalogSharingV1() || !r.SetPartitionGroupingV1() {
					t.Fatal("missing grouping")
				}
				if !r.SetPartitionCatalogSharingV1() || r.SetPartitionCatalogSharingV1() {
					t.Fatal("catalog capability")
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if mode == "swap" {
					f.fault = "table_intx"
				}
				if mode == "marker" {
					f.fault = "tableid_drops_marker"
				}
				var refresh, identity atomic.Int32
				f.probe = func(_ int64, q string, inTx bool) error {
					if q == obColumnsSQL {
						n := refresh.Add(1)
						if n == 1 || mode != "expired" {
							time.Sleep(100 * time.Millisecond)
						} else {
							time.Sleep(time.Millisecond)
						}
						switch mode {
						case "cancel":
							cancel()
						case "failure":
							return errors.New("catalog unavailable")
						}
					}
					if q == obTableIDSQL && inTx {
						identity.Add(1)
					}
					return nil
				}
				out, err := r.Run(ctx)
				want := int32(1)
				if mode == "disabled" {
					want = 8
				}
				// No turn may use an expired result or requeue forever.
				// All eight must fall back to the original inline check once.
				if mode == "expired" {
					want = 9
				}
				if refresh.Load() != want {
					t.Fatalf("catalog calls=%d, want %d", refresh.Load(), want)
				}
				if mode == "cancel" || mode == "failure" {
					if identity.Load() != 0 || !r.catalogCheckedAt.IsZero() || waits != 7 {
						t.Fatal("failed check reused", identity.Load(), r.catalogCheckedAt, waits)
					}
				}
				if mode == "cold" || mode == "disabled" || mode == "expired" {
					expectedWaits := 7
					if mode == "disabled" {
						expectedWaits = 0
					}
					if err != nil || identity.Load() != 8 || out.ConfirmedRows != 8 || len(out.Pending) != 0 || waits != expectedWaits {
						t.Fatalf("err=%v checked=%d rows=%d waits=%d", err, identity.Load(), out.ConfirmedRows, waits)
					}
				} else if err == nil || f.writes.Load() != 0 || len(f.receipts) != 0 || out.ConfirmedRows != 0 {
					t.Fatalf("err=%v writes=%d receipts=%d pending=%d", err, f.writes.Load(), len(f.receipts), len(out.Pending))
				}
			})
		})
	}
}

// Simulate a panic on the worker side without panicking inside database/sql
// (a driver panic can leave its connection locked during test cleanup).
func TestOBSharedCatalogPanic(t *testing.T) {
	f := independentFixture(t, 2)
	r := admissionRunner(t, f, nil)
	if !r.SetPartitionGroupingV1() || !r.SetPartitionCatalogSharingV1() {
		t.Fatal("setup")
	}
	p := &obPipeline{obRun: r, readCtx: t.Context(), events: make(chan *obTurn, 1), running: 1}
	leader := &obTurn{}
	if w, ok := p.claimCatalog(t.Context(), leader); !ok || w != nil {
		t.Fatal("unexpected waiter")
	}
	wait, _ := p.claimCatalog(t.Context(), &obTurn{})
	if wait == nil {
		t.Fatal("missing waiter")
	}
	go func() { defer p.publish(leader); panic("refresh aborted") }()
	p.receive()
	select {
	case <-wait.done:
	default:
		t.Fatal("waiter still blocked")
	}
	if !p.halt.Load() || !p.blocked.Load() || !errors.Is(leader.err, ErrCommitUnknown) || !r.catalogCheckedAt.IsZero() || !wait.verified.IsZero() || p.refreshing != nil {
		t.Fatal("invalid panic handling")
	}
}

// A sibling can pass the outer stop check before the failed refresh is
// published and reach the election only after the coordinator processed it.
func TestOBSharedCatalogLateArrival(t *testing.T) {
	f := independentFixture(t, 2)
	r := admissionRunner(t, f, nil)
	if !r.SetPartitionGroupingV1() || !r.SetPartitionCatalogSharingV1() {
		t.Fatal("setup")
	}
	p := &obPipeline{obRun: r, readCtx: t.Context(), events: make(chan *obTurn, 2), running: 2}
	leader := &obTurn{}
	late := &obTurn{obJob: obJob{conn: f.conns[1], writer: f.req.Writers[1]}}
	checked, next := make(chan struct{}), make(chan struct{})
	go func() {
		defer p.publish(late)
		if p.halt.Load() {
			t.Error("already stopped")
		}
		close(checked)
		<-next
		p.prepare(t.Context(), late)
	}()
	<-checked
	p.claimCatalog(t.Context(), leader)
	leader.err = ErrStructure
	p.publish(leader)
	p.receive()
	close(next)
	p.receive()
	if !p.blocked.Load() || !late.catalog.IsZero() || !r.catalogCheckedAt.IsZero() || p.refreshing != nil || late.tx != nil || late.phase != "await_begin" {
		t.Fatalf("late worker restarted refresh: phase=%s elected=%t published=%t", late.phase, !late.catalog.IsZero(), !r.catalogCheckedAt.IsZero())
	}
}

func TestOBReceiptAcrossCollections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 2)
		seen := map[string]time.Duration{}
		f.req.OnPhaseTiming = func(k string, d time.Duration) { seen[k] = d }
		p := &obPipeline{obRun: admissionRunner(t, f, nil)}
		at := time.Now()
		// Batch 2 finished first but its event did not reach the first collection.
		time.Sleep(10 * time.Millisecond)
		p.collect([]*obTurn{{finished: time.Now()}})
		for i := range p.lastReceipts {
			start := time.Now()
			time.Sleep(time.Duration(i+1) * time.Millisecond)
			p.lastReceipts[i] = obIOInterval{start, time.Now()}
		}
		time.Sleep(time.Millisecond)
		clear(seen)
		p.collect([]*obTurn{{finished: at}})
		for k, ms := range map[string]int{"receipt_wait": 14, "receipt_order": 10, "receipt_coordinator": 4, "receipt_previous_overlap": 3} {
			if seen[k] != time.Duration(ms)*time.Millisecond {
				t.Fatal(k, seen)
			}
		}
	})
}

func TestOBSharedCatalogReadDrain(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 3)
			var waits, txChecks int
			f.req.OnPhaseTiming = func(k string, d time.Duration) {
				if k == "catalog_wait" {
					waits++
				}
				if k == "prepare_begin" {
					txChecks++
				}
			}
			r := admissionRunner(t, f, nil)
			read, stop := context.WithCancel(t.Context())
			defer stop()
			if !r.SetPartitionGroupingV1() || !r.SetPartitionCatalogSharingV1() || deadline && !r.SetPartitionDrainDeadlineV1(time.Now().Add(20*time.Millisecond)) {
				t.Fatal("setup")
			}
			f.probe = func(_ int64, q string, _ bool) error {
				if q == obColumnsSQL {
					time.Sleep(30 * time.Millisecond)
					if !deadline {
						stop()
					}
					time.Sleep(20 * time.Millisecond)
				}
				return nil
			}
			out, err := r.Run(readDrainParent{t.Context(), read})
			if deadline && (err != nil || out.Phase != "ob_time_budget") || !deadline && !errors.Is(err, context.Canceled) || waits != 2 || txChecks != 0 || len(out.Pending) != 0 || f.writes.Load() != 0 || out.NextNumber != 1 {
				t.Fatalf("deadline=%t err=%v phase=%s waits=%d tx=%d next=%d", deadline, err, out.Phase, waits, txChecks, out.NextNumber)
			}
		})
	}
}

func TestOBSharedCatalogRefreshAgain(t *testing.T) {
	for _, mode := range []string{"interval", "1205", "4012"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				rows := int64(4)
				f.req.Remaining.Rows = &rows
				if mode == "interval" {
					f.req.CatalogRecheckInterval = 80 * time.Millisecond
				}
				var checks, waits, releases int
				f.req.OnPhaseTiming = func(k string, d time.Duration) {
					if k == "prepare_catalog" {
						checks++
					}
					if k == "catalog_wait" {
						waits++
					}
				}
				f.hooks.RecoverDeleteTimeout = true
				f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
					releases++
					if b.Number > 2 || d.ErrorNumber != 1205 && d.ErrorNumber != 4012 {
						return ErrReceipt
					}
					return nil
				}
				var calls atomic.Int32
				f.deleteResult = func(id int64) (driver.Result, error) {
					if calls.Add(1) <= 2 {
						// Deliver the lock error while the other issued writer is still
						// in DELETE. A third speculative turn would be a mixed drain.
						if mode != "interval" && id == 2 {
							time.Sleep(20 * time.Millisecond)
						}
						time.Sleep(100 * time.Millisecond)
						if mode != "interval" && id == 1 {
							return nil, &mysql.MySQLError{Number: map[string]uint16{"1205": 1205, "4012": 4012}[mode]}
						}
					}
					return driver.RowsAffected(1), nil
				}
				r := admissionRunner(t, f, nil)
				if !r.SetPartitionGroupingV1() || !r.SetPartitionCatalogSharingV1() {
					t.Fatal("setup")
				}
				f.probe = func(_ int64, q string, _ bool) error {
					if q == obColumnsSQL {
						time.Sleep(5 * time.Millisecond)
					}
					return nil
				}
				out, err := r.Run(t.Context())
				if err != nil || out.Frozen || len(out.Pending) != 0 || out.ConfirmedRows != rows || checks != 2 || waits != 2 || releases != map[string]int{"interval": 0, "1205": 1, "4012": 1}[mode] {
					t.Fatalf("err=%v rows=%d checks=%d waits=%d releases=%d", err, out.ConfirmedRows, checks, waits, releases)
				}
			})
		})
	}
}

// Writer 1 starts with a warm catalog, then registers during 20..170ms.
// Writer 2 refreshes during 3..33ms. Writer 3 joins at 4ms. Both must
// notice the expired result when the coordinator returns from registration.
func TestOBSharedCatalogExpiresDuringPermit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 3)
		rows := int64(3)
		f.req.Remaining.Rows = &rows
		f.req.CatalogRecheckInterval = 80 * time.Millisecond
		var released atomic.Bool
		var checks [4]atomic.Int32
		grant := f.hooks.BeforeStatementWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, b []Batch) ([]StatementPermit, error) {
			if b[0].Number == 1 {
				time.Sleep(150 * time.Millisecond)
				released.Store(true)
			}
			return grant(ctx, b)
		}
		var wait time.Duration
		f.req.OnPhaseTiming = func(k string, d time.Duration) {
			if k == "catalog_wait" {
				wait += d
			}
		}
		r := admissionRunner(t, f, nil)
		if !r.SetPartitionGroupingV1() || !r.SetPartitionCatalogSharingV1() {
			t.Fatal("setup")
		}
		r.catalogCheckedAt = time.Now().Add(time.Millisecond - f.req.CatalogRecheckInterval)
		f.probe = func(id int64, q string, tx bool) error {
			if !tx && id > 1 && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
				time.Sleep(time.Duration(id+1) * time.Millisecond)
			}
			if tx && id == 1 && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") {
				time.Sleep(20 * time.Millisecond)
			}
			if q == obColumnsSQL && checks[id].Add(1) == 1 && id == 2 {
				time.Sleep(30 * time.Millisecond)
			}
			if tx && id > 1 && !released.Load() {
				t.Error("opened transaction behind permit")
			}
			return nil
		}
		out, err := r.Run(t.Context())
		if err != nil || out.ConfirmedRows != rows || wait != 166*time.Millisecond || checks[1].Load() != 0 || checks[2].Load() != 2 || checks[3].Load() != 1 {
			t.Fatalf("err=%v rows=%d wait=%v checks=%d/%d/%d", err, out.ConfirmedRows, wait, checks[1].Load(), checks[2].Load(), checks[3].Load())
		}
	})
}
