//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// A slow registration blocks the coordinator for 190ms. Three other
// transactions finish preparation at +1, +3 and +4 ms after that call.
// A new timer for each arrival would incorrectly take the +7ms peer too.
func TestOBBurstRegistration(t *testing.T) {
	for _, mode := range []string{"legacy", "burst", "outside", "read_stop", "cancel", "lost", "deny"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 4)
				n := int64(4)
				f.req.Remaining.Rows = &n
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				read, stop := context.WithCancel(ctx)
				defer stop()
				if mode == "read_stop" {
					ctx = readDrainParent{ctx, read}
				}
				first := make(chan struct{})
				f.probe = func(id int64, q string, tx bool) error {
					if id > 1 && !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						<-first
					}
					if tx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE") && id > 1 {
						d := [...]time.Duration{0, 0, 1, 3, 4}[id]
						if id == 4 && (mode == "outside" || mode == "read_stop") {
							d = 7
						}
						time.Sleep(d * time.Millisecond)
						if mode == "cancel" && id == 4 {
							cancel()
						}
					}
					return nil
				}
				f.deleteResult = func(id int64) (driver.Result, error) {
					if id == 1 {
						time.Sleep(450 * time.Millisecond)
					}
					return driver.RowsAffected(1), nil
				}
				issue, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
				var groups []int
				f.hooks.BeforeStatementWave = func(c context.Context, bs []Batch) ([]StatementPermit, error) {
					groups = append(groups, len(bs))
					if len(groups) == 1 {
						close(first)
						if mode == "read_stop" {
							time.AfterFunc(194*time.Millisecond, stop)
						}
					}
					time.Sleep(190 * time.Millisecond)
					if mode == "deny" && len(groups) == 2 {
						return nil, ErrBeforeStatement
					}
					return issue(c, bs)
				}
				f.hooks.AfterCommitWave = func(c context.Context, rs []Receipt) error {
					if mode == "lost" {
						return ErrReceipt
					}
					return ack(c, rs)
				}
				seen := map[string]time.Duration{}
				f.req.OnPhaseTiming = func(k string, d time.Duration) { seen[k] = max(seen[k], d) }
				r := admissionRunner(t, f, nil)
				if !r.SetPartitionGroupingV1() {
					t.Fatal("grouping")
				}
				if mode != "legacy" {
					if !r.SetPartitionBurstGroupingV1() || r.SetPartitionBurstGroupingV1() {
						t.Fatal("burst")
					}
				}
				out, err := r.Run(ctx)
				t.Logf("groups=%v queue_max=%v grace=%v", groups, seen["queue"], seen["permit_group_wait"])
				switch mode {
				case "read_stop":
					if !errors.Is(err, context.Canceled) || !slices.Equal(groups, []int{1}) || out.ConfirmedRows != 1 || out.NextNumber != 2 || out.Frozen || len(out.Pending) != 0 || seen["permit_group_wait"] != 3*time.Millisecond {
						t.Fatal(err, groups, out.ConfirmedRows, out.NextNumber, seen)
					}
				case "cancel", "deny":
					if err == nil || f.writes.Load() > 1 || mode == "cancel" && len(groups) != 1 {
						t.Fatal(err, groups, f.writes.Load())
					}
				case "lost":
					if err == nil || !out.Frozen || out.ConfirmedRows != 0 || len(out.Pending) != 4 {
						t.Fatal(err, out.Frozen, out.ConfirmedRows, len(out.Pending))
					}
				default:
					if err != nil || out.ConfirmedRows != 4 || len(out.Pending) != 0 {
						t.Fatal(err, out.ConfirmedRows)
					}
					if mode == "legacy" || mode == "outside" {
						if !slices.Equal(groups, []int{1, 2, 1}) || seen["queue"] < 180*time.Millisecond {
							t.Fatal(groups, seen)
						}
					} else if !slices.Equal(groups, []int{1, 3}) || seen["queue"] != 3*time.Millisecond {
						t.Fatal(groups, seen)
					}
					if mode == "outside" && seen["permit_group_wait"] != 5*time.Millisecond {
						t.Fatal("window reset", seen)
					}
				}
			})
		})
	}
}

func TestOBBurstReceipts(t *testing.T) {
	for _, mode := range []string{"legacy", "burst", "lost", "gap", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 4)
				n := int64(4)
				f.req.Remaining.Rows = &n
				f.probe = func(id int64, q string, tx bool) error {
					if !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						time.Sleep(time.Duration(id) * time.Millisecond)
					}
					return nil
				}
				f.deleteResult = func(id int64) (driver.Result, error) {
					d := [...]time.Duration{0, 10, 200, 201, 201}[id]
					if mode == "gap" && id == 3 {
						d = 250
					}
					time.Sleep(d * time.Millisecond)
					return driver.RowsAffected(1), nil
				}
				if mode == "unknown" {
					f.commitError = func(id int64) error {
						if id == 4 {
							return errors.New("lost")
						}
						return nil
					}
				}
				var groups []int
				ack := f.hooks.AfterCommitWave
				f.hooks.AfterCommitWave = func(c context.Context, rs []Receipt) error {
					groups = append(groups, len(rs))
					for i, rc := range rs {
						if rc.Number != len(f.receipts)+i+1 {
							t.Fatal("receipt gap", rc.Number)
						}
					}
					time.Sleep(140 * time.Millisecond)
					if mode == "lost" && len(groups) == 2 {
						return ErrReceipt
					}
					return ack(c, rs)
				}
				var peak time.Duration
				f.req.OnPhaseTiming = func(k string, d time.Duration) {
					if k == "receipt_wait" {
						peak = max(peak, d)
					}
				}
				r := admissionRunner(t, f, nil)
				if !r.SetPartitionGroupingV1() {
					t.Fatal("grouping")
				}
				if mode != "legacy" {
					if !r.SetPartitionBurstGroupingV1() || r.SetPartitionBurstGroupingV1() {
						t.Fatal("burst")
					}
				}
				out, err := r.Run(t.Context())
				t.Logf("groups=%v wait_max=%v", groups, peak)
				switch mode {
				case "lost":
					if err == nil || !out.Frozen || out.ConfirmedRows != 1 || len(out.Pending) != 3 {
						t.Fatal(err, out.Frozen, out.ConfirmedRows, len(out.Pending))
					}
				case "unknown":
					if !errors.Is(err, ErrCommitUnknown) || !out.Frozen || out.ConfirmedRows != 3 || len(out.Pending) != 1 {
						t.Fatal(err, out.ConfirmedRows, len(out.Pending))
					}
				default:
					want := []int{1, 3}
					if mode == "legacy" {
						want = []int{1, 2, 1}
					}
					if mode == "gap" {
						want = []int{1, 1, 2}
					}
					if err != nil || out.ConfirmedRows != 4 || !slices.Equal(groups, want) || mode == "burst" && peak != 3*time.Millisecond {
						t.Fatal(err, groups, peak)
					}
				}
			})
		})
	}
}

// The newest member has already spent most of its own transaction
// lifetime on metadata. Do not make it wait for the next peer.
func TestOBBurstTightMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		now := time.Now()
		r := &obRun{grouping: true, burstGrouping: true, txLimit: time.Second, now: time.Now}
		r.req.Window.Unlimited = true
		r.req.Remaining.Statement = time.Second
		newTurn := func(age time.Duration) *obTurn {
			return &obTurn{preparedAt: now, preparedOK: true, readObserved: true, op: ctx, obJob: obJob{txLimit: time.Second, writeCtx: ctx, beginRequested: now.Add(-age), page: []Cursor{{}}}}
		}
		p := &obPipeline{obRun: r, ready: []*obTurn{newTurn(0)}, lastPreparedBackend: make([]uint64, 1), running: 2, preparing: 2, readCtx: ctx, lastPermit: obIOInterval{now.Add(-190 * time.Millisecond), now}, events: make(chan *obTurn)}
		go func() { time.Sleep(time.Millisecond); p.events <- newTurn(400 * time.Millisecond) }()
		p.groupPeers(ctx, false)
		if len(p.ready) != 2 || time.Since(now) != time.Millisecond {
			t.Fatal("waited on a short budget", time.Since(now))
		}
	})
}

func TestOBBurstDrainAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		now := time.Now()
		r := &obRun{txLimit: time.Second, now: time.Now}
		if r.SetPartitionBurstGroupingV1() {
			t.Fatal("accepted without grouping")
		}
		r.grouping = true
		if !r.SetPartitionBurstGroupingV1() {
			t.Fatal("missing burst support")
		}
		r.req.Window.Unlimited = true
		r.req.Remaining.Statement = time.Second
		r.drainAt = now.Add(2 * time.Millisecond)
		one := &obTurn{preparedAt: now, op: ctx, obJob: obJob{txLimit: time.Second, writeCtx: ctx, beginRequested: now}}
		two := *one
		p := &obPipeline{obRun: r, ready: []*obTurn{one, &two}, running: 1, preparing: 1, readCtx: ctx, lastPermit: obIOInterval{now.Add(-190 * time.Millisecond), now}}
		p.groupPeers(ctx, false)
		if time.Since(now) != 2*time.Millisecond {
			t.Fatal("drain deadline ignored")
		}
		r.drainAt = time.Time{}
		two.preparedAt = now.Add(-4 * time.Millisecond)
		p.groupPeers(ctx, false)
		if time.Since(now) != 2*time.Millisecond {
			t.Fatal("oldest completion ignored")
		}
	})
}

func TestOBBurstEndsOnEarlierOrUnrelatedEvent(t *testing.T) {
	for _, mode := range []string{"older", "reader"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				now := time.Now()
				r := &obRun{grouping: true, burstGrouping: true, txLimit: time.Second, now: time.Now}
				r.req.Window.Unlimited = true
				r.req.Remaining.Statement = time.Second
				one := &obTurn{preparedAt: now, op: ctx, obJob: obJob{txLimit: time.Second, writeCtx: ctx, beginRequested: now, page: []Cursor{{}}}}
				p := &obPipeline{obRun: r, ready: []*obTurn{one}, lastPreparedBackend: make([]uint64, 1), running: 2, preparing: 1, readCtx: ctx, lastPermit: obIOInterval{now.Add(-190 * time.Millisecond), now}, events: make(chan *obTurn)}
				peer := *one
				if mode == "older" {
					peer.preparedAt = now.Add(-time.Millisecond)
					peer.beginRequested = peer.preparedAt
					peer.readObserved, peer.preparedOK = true, true
					p.preparing++
				} else {
					peer.phase = "await_begin"
				}
				go func() { time.Sleep(time.Millisecond); p.events <- &peer }()
				p.groupPeers(ctx, false)
				if time.Since(now) != time.Millisecond || p.running != 1 {
					t.Fatal(mode, time.Since(now))
				}
			})
		})
	}
}
