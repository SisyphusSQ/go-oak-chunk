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

	mysql "github.com/go-sql-driver/mysql"
)

// A slow reply and the *first* proof overlap the local write fence. No
// second probe can repair a lost connection or stand in for a rollback.
func TestOBPartitionRollbackProof(t *testing.T) {
	for _, mode := range []string{
		"legacy", "late", "mixed", "reverse", "slow_ack", "attempts", "streak", "terminal_lost",
		"tight_idle", "tight_tx", "parent", "cancel", "expired", "drift", "commit_tx_changed",
		"commit_marker_error", "lost_conn", "rollback", "late_ack", "lost_budget", "lost_wait",
		"lost_confirm", "wrapped", "stop", "window", "on_time", "with_commit", "commit_unknown",
	} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { runRollbackProof(t, mode) })
		})
	}
}

func runRollbackProof(t *testing.T, mode string) {
	const writers = 3
	f := independentFixture(t, writers)
	// Exactly one row per partition so the row cap cannot be reached by
	// taking a second page of an already committed sibling.
	f.maxKey = 1
	rows := int64(writers)
	f.req.Remaining.Rows = &rows
	tx, idle := int64(8000000), int64(8000000)
	switch mode {
	case "tight_idle":
		idle = 5000000
	case "tight_tx":
		tx = 5000000
	case "window":
		f.req.Window.End = time.Now().UTC().Add(5 * time.Second)
	case "rollback", "commit_tx_changed", "commit_marker_error":
		f.fault = mode
	case "drift":
		f.driftWriter = 1
	}
	budgetSession(t, f, 3000000, tx, idle)
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	if mode == "parent" {
		var stop context.CancelFunc
		parent, stop = context.WithTimeout(parent, 5*time.Second)
		defer stop()
	}
	var runner OBRunner
	var permits, releases []int
	var first [writers + 1]int
	grant := f.hooks.BeforeStatementWave
	f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
		for _, b := range bs {
			permits = append(permits, b.Number)
			if b.Number <= writers {
				first[b.Writer.ConnectionID] = b.Number
			}
		}
		return grant(ctx, bs)
	}
	waitBatch := 0
	switch mode {
	case "mixed", "lost_wait", "lost_confirm", "wrapped":
		waitBatch = 1
	case "reverse", "attempts", "streak", "terminal_lost", "slow_ack", "with_commit", "commit_unknown":
		waitBatch = 3
	}
	f.hooks.RecoverDeleteTimeout = true
	f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { return ErrReceipt }
	terminal := mode == "attempts" || mode == "streak" || mode == "terminal_lost"
	f.hooks.ReleaseTerminalLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
		if !terminal || b.Number != waitBatch || d.ErrorNumber != 4012 {
			t.Error("invalid terminal wait")
		}
		releases = append(releases, b.Number)
		return nil
	}
	f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
		if terminal || d.ErrorNumber != 4012 || b.Number != waitBatch {
			t.Error("wrong timeout receipt")
		}
		releases = append(releases, b.Number)
		if mode == "lost_wait" {
			return ErrReceipt
		}
		return nil
	}
	var proofs [writers + 1]int
	configureOBDrivers(t, f, func(id uint64, s *mysqlScript) {
		exec := s.exec
		var slow bool
		var due time.Time
		s.observeSQL = func(ctx context.Context, q string) {
			if strings.HasPrefix(q, "DELETE ") {
				end, ok := ctx.Deadline()
				if !ok || time.Until(end) > 4750*time.Millisecond {
					t.Error("extended DELETE")
				}
				due = end.Add(250 * time.Millisecond)
			}
			// Exercise the route read, its warnings and transaction binding
			// independently, across the very same statement boundary.
			if !slow || q != []string{"", "SHOW COUNT(*) WARNINGS", obTxMarkerSQL, obRouteSQL}[first[id]] {
				return
			}
			slow = false
			proofs[id]++
			n := first[id]
			// Model three concurrent route probes finishing just after,
			// just at, and just short of the five-second COMMIT fence.
			delta := []time.Duration{0, 370 * time.Millisecond, time.Millisecond, -3 * time.Millisecond}[n]
			if mode == "on_time" || (mode == "with_commit" || mode == "commit_unknown") && n == 2 {
				delta = -200 * time.Millisecond
			}
			if mode == "expired" {
				delta = 2 * time.Second
			}
			time.Sleep(time.Until(due.Add(delta)))
			if mode == "cancel" {
				cancel()
			}
			if mode == "stop" {
				runner.Stop()
			}
		}
		commit := s.commit
		s.commit = func() error {
			if mode == "commit_unknown" && first[id] == 2 {
				return driver.ErrBadConn
			}
			return commit()
		}
		rb := s.rollback
		s.rollback = func() error {
			if proofs[id] > 0 {
				switch mode {
				case "slow_ack":
					time.Sleep(50 * time.Millisecond)
				case "late_ack":
					time.Sleep(3100 * time.Millisecond)
				}
			}
			return rb()
		}
		once := true
		s.exec = func(q string, a []driver.NamedValue) (driver.Result, error) {
			if !strings.Contains(q, " QUERY_TIMEOUT(3000000)") {
				t.Errorf("unexpected DELETE hint")
			}
			q = strings.Replace(q, " QUERY_TIMEOUT(3000000)", "", 1)
			if !once {
				return exec(q, a)
			}
			once, slow = false, true
			time.Sleep([]time.Duration{0, 3260, 2820, 2470}[first[id]] * time.Millisecond)
			result, err := exec(q, a)
			if mode == "lost_conn" {
				return nil, driver.ErrBadConn
			}
			if first[id] == waitBatch {
				var e error = &mysql.MySQLError{Number: 4012}
				if mode == "wrapped" {
					e = errors.Join(e, context.Canceled)
				}
				return nil, e
			}
			return result, err
		}
	})
	var err error
	runner, err = f.engine.NewRun(parent, f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	r := runner.(*obRun)
	wantReleases := []int{1, 2, 3}
	wantEffects := []Effect{RolledBack, RolledBack, RolledBack}
	wantPermits := []int{1, 2, 3, 4, 5, 6}
	if mode == "with_commit" {
		wantReleases = []int{1, 3}
		wantEffects[1] = Committed
		wantPermits = wantPermits[:5]
	}
	budget := func(_ context.Context, b Batch, stop bool) error {
		if stop || b.Number == waitBatch || int(f.deleteRollbacks.Load()) != len(wantReleases) {
			t.Error("unverified budget release")
		}
		releases = append(releases, b.Number)
		if mode == "lost_budget" {
			return ErrReceipt
		}
		return nil
	}
	confirmations := 0
	confirm := func(_ context.Context, event int, limit string, bs []Batch, es []Effect, confirmed int64, next int) error {
		confirmations++
		if event != 1 || (limit == "terminal") != terminal || !terminal && limit != "" || len(bs) != writers || next != writers+1 ||
			confirmed != int64(writers-len(wantReleases)) || !slices.Equal(es, wantEffects) || !slices.Equal(releases, wantReleases) {
			t.Error("incomplete confirmation")
		}
		if mode == "lost_confirm" || mode == "terminal_lost" {
			return ErrReceipt
		}
		return nil
	}
	installFullPartitionStack(t, r, budget, func(ctx context.Context, event int, limit string, bs []Batch, es []Effect, rows int64, next int) error {
		if waitBatch != 0 {
			t.Error("mixed drain used pure callback")
		}
		return confirm(ctx, event, limit, bs, es, rows, next)
	}, nil)
	reject := func(context.Context, int, string, []Batch, []Effect, int64, int) error { return ErrReceipt }
	if !r.SetPartitionPacingV3() || !r.SetPartitionPacingV4(4200) || !r.SetPartitionDeleteBudgetV1() || !r.SetPartitionMixedRecoveryV1(reject) {
		t.Fatal("stack rejected")
	}
	if mode != "legacy" {
		if r.SetPartitionRollbackProofV1(nil) || !r.SetPartitionRollbackProofV1(confirm) || r.SetPartitionRollbackProofV1(confirm) {
			t.Fatal("proof registration")
		}
	}
	if mode == "streak" {
		r.recovery.streak = obRecoveryMaxConsecutive
	}
	if mode == "attempts" || mode == "terminal_lost" {
		r.lockWait.partitions = map[string]*obLockWaitPartition{"p0": {attempts: 2, size: 1}, "p1": {attempts: 2, size: 1}, "p2": {attempts: 2, size: 1}}
	}
	out, err := r.Run(parent)
	restarts, _, _, streakHit := r.PartitionRecoveryStatsV1()
	if streakHit != (mode == "streak") {
		t.Fatal("incorrect no-progress breaker")
	}
	switch mode {
	case "late", "mixed", "reverse", "slow_ack", "with_commit":
		if err != nil || out.Frozen || out.ConfirmedRows != writers || len(out.Pending) != 0 || len(out.Cursors) != writers || restarts != 1 || confirmations != 1 ||
			f.commits.Load() != writers || int(f.deleteRollbacks.Load()) != len(wantReleases) || !slices.Equal(permits, wantPermits) || proofs != [writers + 1]int{0, 1, 1, 1} {
			t.Fatalf("err=%v frozen=%v pending=%d rows=%d permits=%v releases=%v commits=%d rollbacks=%d cursors=%d restarts=%d confirmations=%d proofs=%v",
				err, out.Frozen, len(out.Pending), out.ConfirmedRows, permits, releases, f.commits.Load(), f.deleteRollbacks.Load(), len(out.Cursors), restarts, confirmations, proofs)
		}
		for _, c := range out.Cursors {
			if slices.Contains(releases, c.Number) {
				t.Error("rolled back cursor")
			}
		}
	case "attempts", "streak":
		if err != ErrWrite || out.Frozen || len(out.Pending) != 0 || restarts != 0 || confirmations != 1 || out.Ack != Durable || out.Effect != RolledBack || out.Last == nil || out.Last.Number != waitBatch || len(permits) != writers || f.commits.Load() != 0 {
			t.Fatalf("terminal err=%v frozen=%v pending=%d releases=%v ack=%v", err, out.Frozen, len(out.Pending), releases, out.Ack)
		}
	case "on_time":
		if err != nil || out.ConfirmedRows != writers || restarts != 0 || len(releases) != 0 || f.commits.Load() != writers {
			t.Fatal(err)
		}
	default:
		if err == nil || f.commits.Load() != 0 || restarts != 0 || len(permits) != writers || len(out.Cursors) != 0 {
			t.Fatalf("unsafe recovery err=%v commits=%d permits=%v", err, f.commits.Load(), permits)
		}
		switch mode {
		case "wrapped", "stop", "window":
		case "commit_unknown":
			if !out.Frozen || out.Dispositions[2].Effect != Unknown || len(releases) != 0 || !errors.Is(err, ErrCommitUnknown) {
				t.Fatal("lost COMMIT did not fence siblings")
			}
		case "lost_wait", "lost_budget", "lost_confirm", "terminal_lost":
			if !out.Frozen {
				t.Fatal("lost receipt not frozen")
			}
		default:
			if !out.Frozen || len(out.Pending) == 0 || len(releases) != 0 || !errors.Is(err, ErrCommitUnknown) {
				t.Fatalf("unproven rollback err=%v pending=%d releases=%v", err, len(out.Pending), releases)
			}
		}
	}
}
