//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

func pressureRunner(t *testing.T, f *obFixture) *obRun {
	t.Helper()
	r := receptionRunner(t, f, true)
	if !r.SetPartitionPacingV1() {
		t.Fatal("pacing")
	}
	if !r.SetPartitionPacingV2() || r.SetPartitionPacingV2() {
		t.Fatal("pacing v2 not installed exactly once")
	}
	return r
}

func TestOBPressureMultiTimeout(t *testing.T) {
	for _, mode := range []string{"retry", "exact", "lost_second", "mixed", "run_limit", "partition_limit", "stop", "rollback", "repeat", "commit_between"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := 2
				if mode == "commit_between" {
					n = 3
				} else if mode == "exact" {
					n = 4
				}
				f := independentFixture(t, n)
				rows := int64(n)
				if n == 3 {
					rows++
				}
				retries := 0
				f.req.OnPhaseTiming = func(k string, _ time.Duration) {
					if k == "delete_retry_4012" {
						retries++
					}
				}
				f.req.Remaining.Rows = &rows
				f.hooks.RecoverDeleteTimeout = true
				var arrived atomic.Int32
				barrier := make(chan struct{})
				repeats := []chan struct{}{make(chan struct{}), make(chan struct{})}
				var order, terminal []int
				var permits []Batch
				issue := f.hooks.BeforeStatementWave
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					permits = append(permits, bs...)
					return issue(ctx, bs)
				}
				f.deleteResult = func(id int64) (driver.Result, error) {
					seq := int(arrived.Add(1))
					if seq == n {
						close(barrier)
					}
					if seq <= n {
						awaitOBPeer(t, barrier, "all active")
						if mode == "commit_between" && permits[1].Writer.ConnectionID == uint64(id) {
							return driver.RowsAffected(1), nil
						}
						if mode == "mixed" && id == 1 {
							return nil, &mysql.MySQLError{Number: 1205}
						}
						return nil, &mysql.MySQLError{Number: 4012}
					}
					if mode == "repeat" {
						if seq > 6 {
							return nil, ErrWrite
						}
						pair := repeats[(seq-3)/2]
						if seq%2 == 0 {
							close(pair)
						}
						awaitOBPeer(t, pair, "repeated timeout pair")
						return nil, &mysql.MySQLError{Number: 4012}
					}
					return driver.RowsAffected(1), nil
				}
				if mode == "rollback" {
					f.fault = "rollback"
				}
				record := func(_ context.Context, rc Receipt) error { order = append(order, rc.Number); return nil }
				f.hooks.AfterCommit = record
				f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
					for _, rc := range rs {
						_ = record(ctx, rc)
					}
					return nil
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
					if f.deleteRollbacks.Load() < 2 || d.ErrorNumber != 4012 || d.Kind != "server" {
						t.Error("release without evidence")
					}
					order = append(order, -b.Number)
					if mode == "lost_second" && b.Number == 2 {
						return ErrReceipt
					}
					if mode == "stop" && b.Number == 1 {
						cancel()
					}
					return nil
				}
				f.hooks.ReleaseTerminalLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
					terminal = append(terminal, b.Number)
					return nil
				}
				r := pressureRunner(t, f)
				if mode == "exact" {
					r.lockWait.total = 6
				}
				if mode == "run_limit" {
					r.lockWait.streak = 3
				}
				if mode == "partition_limit" {
					r.lockWait.partitions = map[string]*obLockWaitPartition{"p1": {attempts: 2, size: 1}}
				}
				out, err := r.Run(ctx)
				t.Log(err, order, terminal, out.ConfirmedRows, out.Frozen, f.writes.Load(), r.lockWait.total)
				switch mode {
				case "retry", "commit_between", "exact":
					want, total := 2, 2
					if mode == "exact" {
						want, total = 4, 10
					}
					if err != nil || out.Frozen || out.ConfirmedRows != rows || len(out.Pending)+len(out.Deferred) != 0 || retries != want || len(order) != int(rows)+want || len(permits) != int(rows)+want || r.lockWait.total != total || len(terminal) != 0 {
						t.Fatal("incomplete recovery")
					}
					if n == 3 && !slices.Equal(order[:3], []int{-1, 2, -3}) {
						t.Fatal(order)
					}
					for i, x := range order {
						if x != i+1 && x != -(i+1) {
							t.Fatal("out of order")
						}
						if x < 0 {
							b := permits[i]
							c := out.Cursors[b.Next.Partition]
							if c.Number <= n || c.Number > len(permits) || permits[c.Number-1].CandidateDigest == b.CandidateDigest {
								t.Fatal("reused failed permit")
							}
						}
					}
				case "lost_second":
					if !errors.Is(err, ErrReceipt) || !out.Frozen || !slices.Equal(order, []int{-1, -2}) || len(permits) != 2 || r.lockWait.total != 0 {
						t.Fatal("lost release allowed restart")
					}
				case "rollback":
					if err == nil || !out.Frozen || len(order)+len(terminal) != 0 || len(permits) != 2 {
						t.Fatal("unsafe rollback")
					}
				case "stop":
					if err == nil || len(permits) != 2 || !slices.Equal(order, []int{-1, -2}) {
						t.Fatal("cancel must finish settlement without restart")
					}
				case "repeat":
					if !errors.Is(err, ErrWrite) || len(terminal) == 0 || len(permits) > 6 || r.lockWait.total > 4 {
						t.Fatal("unbounded retry")
					}
				default:
					if !errors.Is(err, ErrWrite) || len(order) != 0 || !slices.Equal(terminal, []int{1, 2}) || out.Frozen || len(permits) != 2 {
						t.Fatal("unsafe retry")
					}
				}
			})
		})
	}
}

// Deterministic client contention model. The first four calls contend
// with a second cold pair in V1; V2 does not open more transactions
// when the four-slot pipeline is full. No database timing is assumed.
func TestOBPressureColdAndDeleteBurst(t *testing.T) {
	for _, v2 := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 8)
			rows := int64(16)
			f.req.Remaining.Rows = &rows
			var active, peak, checks, calls atomic.Int32
			f.probe = func(_ int64, q string, tx bool) error {
				if tx && q == obTableIDSQL {
					checks.Add(1)
					time.Sleep(40 * time.Millisecond)
				}
				return nil
			}
			f.deleteResult = func(int64) (driver.Result, error) {
				n := active.Add(1)
				defer active.Add(-1)
				for old := peak.Load(); old < n && !peak.CompareAndSwap(old, n); old = peak.Load() {
				}
				if seq := calls.Add(1); n > 4 && (seq == 5 || seq == 6) {
					time.Sleep(1200 * time.Millisecond)
				}
				time.Sleep(250 * time.Millisecond)
				return driver.RowsAffected(1), nil
			}
			var before, gap time.Duration
			f.req.OnPhaseTiming = func(k string, v time.Duration) {
				switch k {
				case "begin_wait":
					before = max(before, v)
				case "receipt_order_normal":
					gap = max(gap, v)
				}
			}
			r := receptionRunner(t, f, true)
			if !r.SetPartitionPacingV1() || v2 && !r.SetPartitionPacingV2() {
				t.Fatal("installation")
			}
			out, err := r.Run(t.Context())
			t.Logf("v2=%t peak=%d maxBegin=%v maxOrder=%v checks=%d", v2, peak.Load(), before, gap, checks.Load())
			if err != nil || out.ConfirmedRows != rows || len(f.receipts) != 16 || active.Load() != 0 || checks.Load() < 8 || r.SetPartitionPacingV2() {
				t.Fatal(err, out.ConfirmedRows)
			}
			for i, rc := range f.receipts {
				if rc.Number != i+1 {
					t.Fatal("out-of-order acknowledgement")
				}
			}
			if v2 && (peak.Load() != 4 || before >= 40*time.Millisecond || gap > 0) || !v2 && (peak.Load() <= 4 || before < 40*time.Millisecond || gap < time.Second) {
				t.Fatal("pressure model did not separate the policies")
			}
		})
	}
}

func TestOBPressureBackoffAndGap(t *testing.T) {
	f := independentFixture(t, 8)
	r := pressureRunner(t, f)
	p := &obPipeline{obRun: r, out: &OBResult{}, width: 4, free: []int{1}, parts: []string{"p0"}}
	now := time.Now()
	later := &obTurn{finished: now}
	head := &obTurn{}
	p.issued = []*obTurn{head, later}
	if !p.receiptGap() {
		t.Fatal("missed out-of-order finish")
	}
	head.finished = now.Add(time.Second)
	if p.receiptGap() {
		t.Fatal("closed gap still blocking")
	}
	p.tuneWidth(p.issued, time.Time{})
	if p.width != 2 || p.clean != 0 {
		t.Fatal("gap did not reduce admission")
	}
	// Three already occupied connections must not create a negative credit.
	p.free = []int{3, 4, 5, 6, 7}
	if err := p.fill(t.Context()); err != nil || p.running != 0 {
		t.Fatal(err, p.running)
	}
	p.recoverWidth(15)
	if p.width != 2 {
		t.Fatal("recovered too soon")
	}
	p.recoverWidth(1)
	if p.width != 3 {
		t.Fatal(p.width)
	}
	for range 3 {
		p.recoverWidth(32)
	}
	if p.width != 4 {
		t.Fatal("exceeded ceiling", p.width)
	}
	head.deleteDiag.Elapsed = 2300 * time.Millisecond
	p.tuneWidth([]*obTurn{head}, time.Time{})
	if p.width != 2 || p.clean != 0 {
		t.Fatal("slow DELETE did not reduce admission")
	}
}
