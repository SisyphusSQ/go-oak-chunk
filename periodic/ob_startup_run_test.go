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

// With four slots and a three-second first scan the original 32-receipt
// window could not use a fifth reader within the first 24 seconds.
func TestOBStartupFirstPages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentPartitions(t, 8, 64)
		f.maxKey = 1
		f.req.Window.End = time.Now().UTC().Add(4 * time.Minute)
		var cold, empty, reading, peak atomic.Int32
		start := time.Now()
		f.probe = func(_ int64, q string, tx bool) error {
			if !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
				if strings.Contains(q, "(`ts`,`id`,`tag`) >") {
					empty.Add(1)
					return nil
				}
				// Stagger the first two pairs. Simultaneous writes correctly
				// fail the low occupancy check even with slow reads.
				k := cold.Add(1)
				n := reading.Add(1)
				if n > 8 {
					t.Error("read above cap")
				}
				if time.Since(start) < 24*time.Second {
					for v := peak.Load(); n > v && !peak.CompareAndSwap(v, n); v = peak.Load() {
					}
				}
				if k <= 2 {
					time.Sleep(1250 * time.Millisecond)
				}
				time.Sleep(3 * time.Second)
				reading.Add(-1)
			}
			return nil
		}
		f.deleteResult = func(int64) (driver.Result, error) {
			time.Sleep(750 * time.Millisecond)
			return driver.RowsAffected(1), nil
		}
		r := adaptiveRunner(t, f)
		if !r.SetPartitionPacingV4(5) {
			t.Fatal("V4")
		}
		out, err := r.Run(t.Context())
		if err != nil || out.Frozen || out.ConfirmedRows != 64 || len(f.receipts) != 64 || len(out.Cursors) != 64 || cold.Load() != 64 || empty.Load() != 64 || peak.Load() < 5 {
			t.Fatalf("err=%v frozen=%v rows=%d receipts=%d cursors=%d reads=%d/%d peak=%d", err, out.Frozen, out.ConfirmedRows, len(f.receipts), len(out.Cursors), cold.Load(), empty.Load(), peak.Load())
		}
		for i, r := range f.receipts {
			if r.Number != i+1 || r.CommittedRows != int64(i+1) {
				t.Fatalf("receipt %d", i)
			}
		}
	})
}

func TestOBStartupTailOrder(t *testing.T) {
	for _, mode := range []string{"short", "cooldown", "full", "empty", "legacy", "tight", "recovery", "pressure", "charged", "reducedLimit", "noCost"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now()
			p := obPipeline{obRun: &obRun{feedbackTarget: 4200, txLimit: 5 * time.Second}, width: 8}
			p.req.Remaining.Statement = 5 * time.Second
			p.req.Remaining.BatchSize = 10
			p.lastPermit = obIOInterval{now.Add(-200 * time.Millisecond), now}
			for i, n := range []int{10, 2, 8, 2} {
				turn := &obTurn{slot: i, op: context.Background(), obJob: obJob{page: make([]Cursor, n), limit: 10, beginRequested: now, txLimit: 5 * time.Second, writeCtx: context.Background()}}
				p.ready = append(p.ready, turn)
			}
			prior := &obTurn{}
			p.issued = []*obTurn{prior}
			want := []int{0, 1, 2, 3}
			switch mode {
			case "short":
				want = []int{1, 3, 2, 0}
			case "cooldown":
				p.feedback.cooldown = 1
			case "full":
				for _, t := range p.ready {
					t.page = make([]Cursor, 10)
				}
			case "empty":
				p.ready[1].page = nil
			case "legacy":
				p.feedbackTarget = 0
			case "tight":
				p.ready[0].beginRequested = now.Add(-4 * time.Second)
			case "recovery":
				p.groupRecovery = true
			case "pressure":
				p.feedback.pressure = obFirstPressure
			case "charged":
				p.ready[1].batch.Number = 1
			case "reducedLimit":
				p.ready[1].limit = 2
			case "noCost":
				p.lastPermit = obIOInterval{}
			}
			p.orderTail(now)
			for i, x := range p.ready {
				if x.slot != want[i] {
					t.Fatalf("slot %d at %d", x.slot, i)
				}
			}
			if p.issued[0] != prior {
				t.Fatal("reordered an issued turn")
			}
		})
	}
}

// The second wave mixes single-row tails and two-row pages. Keep the
// driver's transaction and routing checks for both sizes.
func TestOBStartupTailRun(t *testing.T) {
	for _, fail := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			f := independentPartitions(t, 2, 4)
			f.req.Remaining.BatchSize = 2
			f.maxKey = 1
			var empty atomic.Int32
			configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
				// Let p2 finish preparation first, within the grouping grace
				// of the smaller p3. Registration must reverse this order.
				begin := 10 * time.Millisecond
				s.observeBegin = func(context.Context) { time.Sleep(begin) }
				query, exec := s.query, s.exec
				s.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
					if strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						if len(args) > 3 {
							empty.Add(1)
						} else if strings.Contains(q, "`p3`") {
							begin = 11 * time.Millisecond
						} else if strings.Contains(q, "`p2`") {
							return mysqlRows("ts,id,tag", []driver.Value{"2026-01-01 00:00:00.123456", int64(1), "001"}, []driver.Value{"2026-01-01 00:00:00.123456", int64(2), "001"}), nil
						}
					}
					return query(q, args)
				}
				s.exec = func(q string, args []driver.NamedValue) (driver.Result, error) {
					time.Sleep(15 * time.Millisecond)
					const pair = "(?,?),(?,?)"
					r, err := exec(strings.Replace(q, pair, "(?,?)", 1), args)
					if err == nil && strings.Contains(q, pair) {
						if fail && strings.Contains(q, "`p2`") {
							return nil, ErrCandidate
						}
						return driver.RowsAffected(2), nil
					}
					return r, err
				}
			})
			register := f.hooks.BeforeStatementWave
			var registered []Batch
			mixed := false
			f.hooks.BeforeStatementWave = func(ctx context.Context, b []Batch) ([]StatementPermit, error) {
				for i, x := range b {
					if x.Number != len(registered)+1 || f.calls[x.Number-1] != x.Number {
						t.Error("permit order")
					}
					if len(registered) >= 2 && i > 0 && b[i-1].Limit > x.Limit {
						t.Error("larger tail first")
					}
					registered = append(registered, x)
				}
				if b[0].Limit != b[len(b)-1].Limit {
					mixed = true
				}
				time.Sleep(160 * time.Millisecond)
				return register(ctx, b)
			}
			r := adaptiveRunner(t, f)
			if !r.SetPartitionPacingV4(10) {
				t.Fatal("V4")
			}
			out, err := r.Run(t.Context())
			if !mixed || len(registered) != 4 || registered[2].Limit != 1 || registered[3].Limit != 2 {
				t.Fatal("missing mixed permit wave")
			}
			var rows int64
			for i, x := range f.receipts {
				rows += x.AffectedRows
				if x.Number != i+1 || x.CommittedRows != rows || x.Batch.CandidateDigest != registered[i].CandidateDigest || x.AffectedRows != int64(registered[i].Limit) {
					t.Fatal("receipt order", i)
				}
			}
			if fail {
				_, advanced := out.Cursors["p2"]
				if err == nil || f.deleteRollbacks.Load() == 0 || advanced || out.ConfirmedRows != rows {
					t.Fatalf("failed tail: %v rollbacks=%d cursor=%t rows=%d/%d", err, f.deleteRollbacks.Load(), advanced, out.ConfirmedRows, rows)
				}
			} else if err != nil || out.Frozen || rows != 5 || out.ConfirmedRows != 5 || len(f.receipts) != 4 || len(out.Cursors) != 4 || empty.Load() != 4 {
				t.Fatalf("err=%v rows=%d empty=%d", err, rows, empty.Load())
			}
		})
	}
}
