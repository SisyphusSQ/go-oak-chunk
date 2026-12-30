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

	mysql "github.com/go-sql-driver/mysql"
)

// The first DELETE returns only after registration of the second batch
// has consumed its write reserve. Both txs must close before any release.
func TestOBMixedRecovery(t *testing.T) {
	for _, mode := range []string{
		"recover", "dispatch", "legacy", "1205", "wrapped", "wait_rollback", "aged_rollback",
		"lost_wait", "lost_aged", "lost_confirmation", "cancel", "attempts", "streak", "budget",
		"permit_race", "permit_legacy", "permit_rollback", "permit_lost", "permit_1205", "permit_terminal",
	} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				f.txLimitMicros = 240000
				permitRace := strings.HasPrefix(mode, "permit_")
				if permitRace {
					budgetSession(t, f, 3000000, 8000000, 8000000)
				}
				rows := int64(2)
				f.req.Remaining.Rows = &rows
				started, aged := make(chan struct{}), make(chan struct{})
				var retries atomic.Int32
				f.req.OnPhaseTiming = func(phase string, _ time.Duration) {
					if phase == "delete_retry_4012" {
						retries.Add(1)
					}
				}
				var delayDispatch atomic.Bool
				agePermit := func() {
					if permitRace {
						// Let the first writer publish its timeout before
						// registration returns, without consuming the budget.
						close(aged)
						synctest.Wait()
						return
					}
					time.Sleep(175 * time.Millisecond)
					close(aged)
				}
				f.probe = func(id int64, q string, inTx bool) error {
					if id == 2 && inTx && delayDispatch.Swap(false) {
						agePermit()
					}
					if id == 2 && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						awaitOBPeer(t, started, "first DELETE")
					}
					return nil
				}
				var first atomic.Bool
				f.deleteResult = func(int64) (driver.Result, error) {
					if !first.CompareAndSwap(false, true) {
						return driver.RowsAffected(1), nil
					}
					close(started)
					awaitOBPeer(t, aged, "second permit")
					e := &mysql.MySQLError{Number: 4012}
					if mode == "1205" || mode == "permit_1205" {
						e.Number = 1205
					}
					if mode == "wrapped" {
						return nil, errors.Join(e, context.Canceled)
					}
					return nil, e
				}
				permit := f.hooks.BeforeStatementWave
				var issued []Batch
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					issued = append(issued, bs...)
					if bs[0].Number == 2 {
						if mode == "dispatch" {
							delayDispatch.Store(true)
						} else {
							agePermit()
						}
					}
					return permit(ctx, bs)
				}
				var releases []int
				var rolled atomic.Int32
				f.hooks.RecoverDeleteTimeout = true
				f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
					if rolled.Load() != 2 || d.ErrorNumber != 4012 {
						t.Error("unverified release")
					}
					releases = append(releases, b.Number)
					if mode == "lost_wait" {
						return ErrReceipt
					}
					return nil
				}
				f.hooks.ReleaseTerminalLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
					if mode == "permit_terminal" && d.ErrorNumber == 4012 && b.Number == 1 && rolled.Load() == 2 {
						releases = append(releases, b.Number)
						return nil
					}
					t.Error("unexpected terminal release")
					return ErrReceipt
				}
				f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
					releases = append(releases, b.Number)
					if mode == "lost_aged" || mode == "permit_lost" {
						return ErrReceipt
					}
					return nil
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				rr, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				r := rr.(*obRun)
				configureOBDrivers(t, f, func(id uint64, s *mysqlScript) {
					if permitRace {
						exec := s.exec
						s.exec = func(q string, args []driver.NamedValue) (driver.Result, error) {
							return exec(strings.Replace(q, " QUERY_TIMEOUT(3000000)", "", 1), args)
						}
					}
					rb := s.rollback
					s.rollback = func() error {
						if mode == "wait_rollback" && id == f.req.Writers[0].ConnectionID || (mode == "aged_rollback" || mode == "permit_rollback") && id == f.req.Writers[1].ConnectionID {
							return ErrRollback
						}
						rolled.Add(1)
						return rb()
					}
				})
				installFullPartitionStack(t, r, nil, func(context.Context, int, string, []Batch, []Effect, int64, int) error {
					t.Error("pure callback")
					return ErrReceipt
				}, nil)
				confirmed := 0
				confirm := func(_ context.Context, id int, limit string, bs []Batch, es []Effect, n int64, next int) error {
					confirmed++
					wantLimit := ""
					if mode == "permit_terminal" {
						wantLimit = "terminal"
					}
					if id != 1 || limit != wantLimit || len(bs) != 2 || bs[0].Number != 1 || bs[1].Number != 2 || !slices.Equal(es, []Effect{RolledBack, NoWrite}) || n != 0 || next != 3 || !slices.Equal(releases, []int{1, 2}) {
						t.Error("bad mixed evidence")
					}
					if mode == "lost_confirmation" {
						return ErrReceipt
					}
					if mode == "cancel" {
						cancel()
					}
					return nil
				}
				standard := confirm
				if permitRace {
					standard = func(context.Context, int, string, []Batch, []Effect, int64, int) error {
						t.Error("unexpired permit used the old budget callback")
						return ErrReceipt
					}
				}
				if mode != "legacy" && (r.SetPartitionMixedRecoveryV1(nil) || !r.SetPartitionMixedRecoveryV1(standard) || r.SetPartitionMixedRecoveryV1(standard)) {
					t.Fatal("opt in")
				}
				if permitRace && (!r.SetPartitionDeleteBudgetV1() || mode != "permit_legacy" && !r.SetPartitionRollbackProofV1(confirm)) {
					t.Fatal("proof opt in")
				}
				switch mode {
				case "attempts":
					r.lockWait.partitions = map[string]*obLockWaitPartition{"p0": {attempts: 2, size: 1}, "p1": {attempts: 2, size: 1}}
				case "streak", "permit_terminal":
					r.lockWait.streak = 3
				case "budget":
					r.recovery.streak = 3
				}
				out, err := r.Run(ctx)
				restarts, _, _, _ := r.PartitionRecoveryStatsV1()
				if mode == "recover" || mode == "dispatch" || mode == "permit_race" {
					if err != nil || out.Frozen || confirmed != 1 || restarts != 1 || r.lockWait.total != 1 || retries.Load() != 1 || len(issued) != 4 || !slices.Equal(f.calls, []int{1, 2, 3, 4}) || f.writes.Load() != 3 || out.ConfirmedRows != 2 || len(out.Cursors) != 2 {
						t.Fatalf("err=%v frozen=%t releases=%v issued=%v writes=%d restarts=%d rows=%d", err, out.Frozen, releases, f.calls, f.writes.Load(), restarts, out.ConfirmedRows)
					}
					for _, b := range issued[2:] {
						if b.CandidateDigest == issued[0].CandidateDigest || b.CandidateDigest == issued[1].CandidateDigest {
							t.Error("permit reused")
						}
					}
					return
				}
				if err == nil || restarts != 0 || retries.Load() != 0 || len(issued) != 2 || f.writes.Load() != 1 || len(out.Cursors) != 0 {
					t.Fatalf("unsafe restart err=%v calls=%v releases=%v", err, f.calls, releases)
				}
				switch mode {
				case "permit_terminal":
					if !errors.Is(err, ErrWrite) || out.Frozen || out.Ack != Durable || confirmed != 1 || len(out.Pending) != 0 || !slices.Equal(releases, []int{1, 2}) {
						t.Fatalf("mixed terminal settlement err=%v frozen=%v ack=%v confirmed=%d released=%v", err, out.Frozen, out.Ack, confirmed, releases)
					}
				case "lost_wait", "lost_aged", "lost_confirmation", "permit_lost":
					want := 2
					if mode == "lost_wait" {
						want = 1
					}
					if !out.Frozen || len(releases) != want || (confirmed == 1) != (mode == "lost_confirmation") {
						t.Fatalf("lost receipt frozen=%v releases=%v confirmed=%d", out.Frozen, releases, confirmed)
					}
				case "cancel":
					if confirmed != 1 || !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				case "wrapped":
					if len(out.Pending) != 2 || len(releases) != 0 || confirmed != 0 {
						t.Fatal("joined error accepted as direct timeout")
					}
				default:
					if len(releases) != 0 || confirmed != 0 || !out.Frozen {
						t.Fatalf("unexpected settlement mode=%s err=%v releases=%v frozen=%t", mode, err, releases, out.Frozen)
					}
				}
			})
		})
	}
}
