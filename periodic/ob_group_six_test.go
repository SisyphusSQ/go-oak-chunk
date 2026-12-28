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
)

// Align writes on a virtual clock until V4 reaches six slots. The
// followers finish during the first receipt. Starting a read immediately
// after that callback would park it behind the second receipt.
func TestOBFeedbackSixRefillAfterSettlement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tick = 1500 * time.Millisecond
		f := independentFixture(t, 6)
		rows := int64(300)
		f.maxKey = rows
		f.req.Remaining.Rows = &rows
		f.req.Window.End = time.Now().UTC().Add(5 * time.Minute)
		start := time.Now()
		split := start.Add(60 * tick)
		var leader, reads atomic.Int64
		f.probe = func(_ int64, q string, tx bool) error {
			if !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
				reads.Add(1)
				time.Sleep(20 * time.Millisecond)
			}
			return nil
		}
		issue, settle := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
			if time.Now().After(split.Add(-tick)) && time.Now().Before(split) {
				leader.CompareAndSwap(0, int64(bs[0].Writer.ConnectionID))
			}
			return issue(ctx, bs)
		}
		f.deleteResult = func(id int64) (driver.Result, error) {
			end := start.Add((time.Since(start)/tick + 1) * tick)
			if end.Equal(split) && id != leader.Load() {
				end = end.Add(100 * time.Millisecond)
			}
			time.Sleep(time.Until(end))
			return driver.RowsAffected(1), nil
		}
		var groups []int
		var before int64
		f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
			check := !time.Now().Before(split) && time.Now().Before(split.Add(tick))
			if check {
				if len(groups) == 0 {
					before = reads.Load()
				}
				groups = append(groups, len(rs))
			}
			time.Sleep(150 * time.Millisecond)
			if check && reads.Load() != before {
				t.Error("read started before both prefixes settled")
			}
			return settle(ctx, rs)
		}
		r := adaptiveRunner(t, f)
		if !r.SetPartitionPacingV4(10) {
			t.Fatal("V4")
		}
		out, err := r.Run(t.Context())
		if err != nil || out.Frozen || out.ConfirmedRows != rows || int64(len(f.receipts)) != rows || reads.Load() != rows {
			t.Fatal(err, out.ConfirmedRows, reads.Load(), len(f.receipts))
		}
		// After the split only a partial refill fits the remaining budget.
		if remaining := rows - before; remaining <= 0 || remaining >= 6 {
			t.Fatalf("expected partial final refill, got %d remaining", remaining)
		}
		if len(groups) != 2 || groups[0] != 1 || groups[1] != 5 {
			t.Fatal("expected one head and five followers", groups)
		}
		for i, rc := range f.receipts {
			if rc.Number != i+1 || rc.CommittedRows != int64(i+1) {
				t.Fatal("receipt order", i)
			}
		}
	})
}

func TestOBFeedbackSixLoneReceipt(t *testing.T) {
	const ms = time.Millisecond
	for _, tc := range []struct {
		name                  string
		permit, arrival, want time.Duration
	}{
		{"late", 150, 46, 46}, {"pair", 150, 12, 40}, {"short_permit", 149, 0, 40}, {"deadline", 150, 0, 48}, {"drain", 150, 0, 7},
		{"initial", 150, 0, 32}, {"cap", 150, 0, 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, now := t.Context(), time.Now()
				r := adaptiveRunner(t, independentFixture(t, 6))
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				peer := &obTurn{writing: true}
				p := &obPipeline{obRun: r, width: 6, running: 2, readCtx: ctx, events: make(chan *obTurn, 2), issued: []*obTurn{{finished: now}, peer, {writing: true}}}
				p.feedback.window = &obFeedbackWindow{batches: 12, activeSum: 36, receipts: 7, stages: obStageTotals{beginWait: time.Second}}
				p.lastPermit = obIOInterval{now.Add(-tc.permit * ms), now}
				p.lastReceipts[1] = obIOInterval{now.Add(-120 * ms), now}
				switch tc.name {
				case "initial":
					p.lastReceipts[1] = obIOInterval{}
				case "cap":
					p.lastReceipts[1].start = now.Add(-150 * ms)
				case "drain":
					r.drainAt = now.Add(7 * ms)
				}
				if tc.arrival > 0 {
					go func() { time.Sleep(tc.arrival * ms); peer.wroteAt = time.Now(); p.events <- peer }()
				}
				p.groupPeers(ctx, true)
				elapsed := time.Since(now)
				if tc.arrival > 0 && p.running != 1 {
					<-p.events
					t.Fatal("missed receipt")
				}
				if elapsed != tc.want*ms {
					t.Fatal(elapsed)
				}
			})
		})
	}
}
