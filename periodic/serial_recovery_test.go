package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

func TestSerialDiagnosticRedactionAndDirectClassification(t *testing.T) {
	if !(MySQLEngine{}).SupportsSerialLockWaitRecoveryV1() ||
		!(MySQLPartitionEngine{}).SupportsSerialLockWaitRecoveryV1() ||
		!(PrimaryEngine{}).SupportsSerialLockWaitRecoveryV1() ||
		!(TiDBEngine{}).SupportsSerialLockWaitRecoveryV1() {
		t.Fatal("all serial engines must advertise SupportsSerialLockWaitRecoveryV1")
	}

	raw := &mysql.MySQLError{Number: 1205, Message: "private row key secret"}
	if got := directServerErrorNumber(raw); got != 1205 {
		t.Fatalf("direct error number = %d, want 1205", got)
	}
	wrapped := fmt.Errorf("outer: %w", raw)
	if got := directServerErrorNumber(wrapped); got != 0 {
		t.Fatalf("wrapped error must not be directly actionable, got %d", got)
	}
	joined := errors.Join(raw, context.Canceled)
	if got := directServerErrorNumber(joined); got != 0 {
		t.Fatalf("joined error must not be directly actionable, got %d", got)
	}

	diag := classifyBatchDiagnostic("execute", wrapped, context.Background(), true, 10*time.Millisecond, 25*time.Millisecond)
	if diag.Phase != "execute" || diag.Kind != "server" || diag.ErrorNumber != 1205 || !diag.Registered || diag.Before != 10*time.Millisecond || diag.Elapsed != 25*time.Millisecond {
		t.Fatalf("unexpected diagnostic: %+v", diag)
	}
	if !isMySQLRetryableError(1205) || !isMySQLRetryableError(1213) || !isMySQLRetryableError(3024) || isMySQLRetryableError(9007) || isMySQLRetryableError(1064) {
		t.Fatal("mysql retryable matrix mismatch")
	}
	for _, code := range []uint16{1205, 1213, 3024, 9007, 8022, 8028} {
		if !isTiDBRetryableError(code) {
			t.Fatalf("tidb should allow %d", code)
		}
	}
	if isTiDBRetryableError(1064) || isTiDBRetryableError(4012) {
		t.Fatal("tidb retryable matrix admitted non-retryable code")
	}
}

func newMySQLSerialRecoveryFixture(t *testing.T, totalRows int64, batchSize int) (*runFixture, *[]int64, *[]int) {
	t.Helper()
	f := newRunFixture(t, true)
	f.req.Remaining.BatchSize = batchSize
	rowsLimit := totalRows
	f.req.Remaining.Rows = &rowsLimit
	f.hooks.BeforeBatch = func(_ context.Context, b Batch) error {
		if f.inTx || b.CandidateDigest == "" {
			t.Error("prepare inside transaction or missing digest")
		}
		return nil
	}
	f.hooks.BeforeStatement = func(_ context.Context, b Batch) (StatementPermit, error) {
		if !f.inTx {
			t.Error("fence outside transaction")
		}
		return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
	}
	var deletedIDs []int64
	var pageLimits []int
	return f, &deletedIDs, &pageLimits
}

func makeMySQLSerialScript(t *testing.T, f *runFixture, totalRows int64, lockErrFn func(attempt int) error, execErrFn func(attempt int, n int64) (driver.Result, error), commitErrFn func() error, rollbackErrFn func() error) (*[]int, *[]int64) {
	t.Helper()
	var pages []int
	var deleted []int64
	lockCalls := 0
	execCalls := 0
	f.conn = newScriptConn(t, &mysqlScript{
		query: func(q string, args []driver.NamedValue) (driver.Rows, error) {
			switch {
			case strings.HasSuffix(q, "FOR UPDATE") && !strings.Contains(q, "LIMIT 0 FOR UPDATE"):
				lockCalls++
				if lockErrFn != nil {
					if err := lockErrFn(lockCalls); err != nil {
						return nil, err
					}
				}
				return f.query(q, args)
			case strings.HasPrefix(q, "SELECT `id`, `ts`"):
				after := int64(0)
				if len(args) > 3 {
					after = args[4].Value.(int64)
				}
				n := int(args[len(args)-1].Value.(int64))
				pages = append(pages, n)
				var data [][]driver.Value
				for id := after + 1; id <= totalRows && len(data) < n; id++ {
					data = append(data, []driver.Value{id, []byte("2025-12-31 23:59:59.123456")})
				}
				return mysqlRows("id,ts", data...), nil
			default:
				return f.query(q, args)
			}
		},
		exec: func(q string, args []driver.NamedValue) (driver.Result, error) {
			execCalls++
			f.deletes++
			n := args[len(args)-1].Value.(int64)
			if execErrFn != nil {
				res, err := execErrFn(execCalls, n)
				if err != nil {
					return nil, err
				}
				for _, key := range args[2 : 2+n] {
					deleted = append(deleted, key.Value.(int64))
				}
				return res, nil
			}
			for _, key := range args[2 : 2+n] {
				deleted = append(deleted, key.Value.(int64))
			}
			return driver.RowsAffected(n), nil
		},
		begin: func() error { f.inTx = true; return nil },
		commit: func() error {
			f.inTx = false
			if commitErrFn != nil {
				return commitErrFn()
			}
			return nil
		},
		rollback: func() error {
			f.inTx = false
			if rollbackErrFn != nil {
				return rollbackErrFn()
			}
			return nil
		},
	})
	return &pages, &deleted
}

func TestMySQLTimeLockWaitRecoveryAndTerminalSettlement(t *testing.T) {
	t.Run("execute_1205_halves_batch_and_advances_batch_number", func(t *testing.T) {
		f, _, _ := newMySQLSerialRecoveryFixture(t, 5, 4)
		f.req.Remaining.Rows = nil
		pages, deleted := makeMySQLSerialScript(t, f, 5, nil, func(attempt int, n int64) (driver.Result, error) {
			if attempt == 1 {
				return nil, &mysql.MySQLError{Number: 1205, Message: "private lock wait"}
			}
			return driver.RowsAffected(n), nil
		}, nil, nil)

		var released []Batch
		var diags []BatchDiagnostic
		var receipts []int
		f.hooks.AfterCommit = func(_ context.Context, rc Receipt) error {
			receipts = append(receipts, rc.Number)
			return nil
		}
		f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d BatchDiagnostic) error {
			released = append(released, b)
			diags = append(diags, d)
			return nil
		}
		runner := f.create().(*mysqlRun)
		runner.lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if err != nil {
			t.Fatalf("unexpected err=%v out=%+v", err, out)
		}
		if out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 5 || out.Batches != 3 || out.NextNumber != 5 || out.Diagnostic != nil {
			t.Fatalf("unexpected result: %+v", out)
		}
		if len(released) != 1 || released[0].Number != 1 || released[0].Limit != 4 || !diags[0].Registered || diags[0].Phase != "execute" || diags[0].Kind != "server" || diags[0].ErrorNumber != 1205 {
			t.Fatalf("unexpected release: %+v %+v", released, diags)
		}
		if !slices.Equal(receipts, []int{2, 3, 4}) || !slices.Equal(*pages, []int{4, 2, 2, 2, 2}) || !slices.Equal(*deleted, []int64{1, 2, 3, 4, 5}) {
			t.Fatalf("receipts=%v pages=%v deleted=%v", receipts, *pages, *deleted)
		}
		total, streakHit, totalHit := runner.SerialLockWaitStatsV1()
		if total != 1 || streakHit || totalHit {
			t.Fatalf("stats=(%d,%v,%v)", total, streakHit, totalHit)
		}
	})

	t.Run("lock_1213_recovers_without_consuming_registered_batch_number", func(t *testing.T) {
		f, _, _ := newMySQLSerialRecoveryFixture(t, 4, 4)
		f.req.Remaining.Rows = nil
		pages, deleted := makeMySQLSerialScript(t, f, 4, func(attempt int) error {
			if attempt == 1 {
				return &mysql.MySQLError{Number: 1213, Message: "private deadlock"}
			}
			return nil
		}, nil, nil, nil)

		var stmts []int
		var released []BatchDiagnostic
		var receipts []int
		origStmt := f.hooks.BeforeStatement
		f.hooks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) {
			stmts = append(stmts, b.Number)
			return origStmt(ctx, b)
		}
		f.hooks.AfterCommit = func(_ context.Context, rc Receipt) error {
			receipts = append(receipts, rc.Number)
			return nil
		}
		f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d BatchDiagnostic) error {
			if b.Number != 1 {
				t.Errorf("lock release batch=%d want 1", b.Number)
			}
			released = append(released, d)
			return nil
		}
		runner := f.create().(*mysqlRun)
		runner.lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if err != nil || out.ConfirmedRows != 4 || out.Batches != 2 || out.NextNumber != 3 {
			t.Fatalf("out=%+v err=%v", out, err)
		}
		if len(released) != 1 || released[0].Registered || released[0].Phase != "lock" || released[0].ErrorNumber != 1213 {
			t.Fatalf("unexpected lock release: %+v", released)
		}
		if !slices.Equal(stmts, []int{1, 2}) || !slices.Equal(receipts, []int{1, 2}) || !slices.Equal(*pages, []int{4, 2, 2, 2}) || !slices.Equal(*deleted, []int64{1, 2, 3, 4}) {
			t.Fatalf("stmts=%v receipts=%v pages=%v deleted=%v", stmts, receipts, *pages, *deleted)
		}
	})

	t.Run("consecutive_cap_with_and_without_terminal_hook", func(t *testing.T) {
		for _, withTerminal := range []bool{false, true} {
			t.Run(fmt.Sprintf("terminal=%v", withTerminal), func(t *testing.T) {
				f, _, _ := newMySQLSerialRecoveryFixture(t, 10, 8)
				makeMySQLSerialScript(t, f, 10, nil, func(_ int, _ int64) (driver.Result, error) {
					return nil, &mysql.MySQLError{Number: 1205, Message: "private permanent contention"}
				}, nil, nil)
				var retried, terminal []int
				f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d BatchDiagnostic) error {
					retried = append(retried, b.Number)
					return nil
				}
				if withTerminal {
					f.hooks.ReleaseTerminalLockWait = func(_ context.Context, b Batch, d BatchDiagnostic) error {
						terminal = append(terminal, b.Number)
						return nil
					}
				}
				runner := f.create().(*mysqlRun)
				runner.lockWait.backoffBase = time.Millisecond
				out, err := runner.Run(context.Background())
				if !errors.Is(err, ErrWrite) || strings.Contains(err.Error(), "private") {
					t.Fatalf("err=%v", err)
				}
				if out.Effect != RolledBack || out.Phase != "execute" || out.Diagnostic == nil || out.Diagnostic.ErrorNumber != 1205 || !out.Diagnostic.Registered {
					t.Fatalf("out=%+v", out)
				}
				if !slices.Equal(retried, []int{1, 2, 3}) {
					t.Fatalf("retried=%v", retried)
				}
				if withTerminal {
					if out.Ack != Durable || out.NextNumber != 5 || !slices.Equal(terminal, []int{4}) {
						t.Fatalf("terminal out=%+v terminal=%v", out, terminal)
					}
				} else if out.Ack != NotDue || out.NextNumber != 4 || len(terminal) != 0 {
					t.Fatalf("non-terminal out=%+v", out)
				}
				total, streakHit, totalHit := runner.SerialLockWaitStatsV1()
				if total != 3 || !streakHit || totalHit {
					t.Fatalf("stats=(%d,%v,%v)", total, streakHit, totalHit)
				}
			})
		}
	})

	t.Run("total_cap_stops_across_intermittent_commits", func(t *testing.T) {
		f, _, _ := newMySQLSerialRecoveryFixture(t, 40, 2)
		makeMySQLSerialScript(t, f, 40, nil, func(attempt int, n int64) (driver.Result, error) {
			if attempt%2 == 1 {
				return nil, &mysql.MySQLError{Number: 3024, Message: "private query timeout"}
			}
			return driver.RowsAffected(n), nil
		}, nil, nil)
		f.hooks.ReleaseLockWait = func(context.Context, Batch, BatchDiagnostic) error { return nil }
		runner := f.create().(*mysqlRun)
		runner.lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if !errors.Is(err, ErrWrite) || out.Effect != RolledBack || out.Diagnostic == nil || out.Diagnostic.ErrorNumber != 3024 {
			t.Fatalf("out=%+v err=%v", out, err)
		}
		total, streakHit, totalHit := runner.SerialLockWaitStatsV1()
		if total != serialLockWaitMaxTotal || streakHit || !totalHit || out.Batches != serialLockWaitMaxTotal {
			t.Fatalf("stats=(%d,%v,%v) batches=%d", total, streakHit, totalHit, out.Batches)
		}
	})

	t.Run("stable_commits_ramp_batch_size_back_up", func(t *testing.T) {
		f, _, _ := newMySQLSerialRecoveryFixture(t, 30, 4)
		f.req.Remaining.Rows = nil
		pages, _ := makeMySQLSerialScript(t, f, 30, nil, func(attempt int, n int64) (driver.Result, error) {
			if attempt == 1 {
				return nil, &mysql.MySQLError{Number: 1205}
			}
			return driver.RowsAffected(n), nil
		}, nil, nil)
		f.hooks.ReleaseLockWait = func(context.Context, Batch, BatchDiagnostic) error { return nil }
		runner := f.create().(*mysqlRun)
		runner.lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if err != nil || out.ConfirmedRows != 30 {
			t.Fatalf("out=%+v err=%v", out, err)
		}
		// Initial 4 -> 1205 -> 10 batches of 2 (20 rows) -> ramps back to 4 for remaining 10 rows (4, 4, 2).
		if (*pages)[0] != 4 || (*pages)[1] != 2 || (*pages)[10] != 2 || (*pages)[11] != 4 {
			t.Fatalf("expected ramp back to 4 after 10 stable commits, got pages=%v", *pages)
		}
	})

	t.Run("fail_closed_boundaries", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			execErr     error
			commitErr   error
			rollbackErr error
			releaseErr  error
			releasePan  bool
			wantErr     error
			wantEffect  Effect
			wantAck     Ack
			wantPhase   string
			wantCode    uint16
			wantRelCall int
		}{
			{
				name: "non_retryable_server_error", execErr: &mysql.MySQLError{Number: 1064, Message: "private syntax"},
				wantErr: ErrWrite, wantEffect: RolledBack, wantAck: NotDue, wantPhase: "execute", wantCode: 1064,
			},
			{
				name: "wrapped_1205_not_retried", execErr: fmt.Errorf("wrap: %w", &mysql.MySQLError{Number: 1205, Message: "private"}),
				wantErr: ErrWrite, wantEffect: RolledBack, wantAck: NotDue, wantPhase: "execute", wantCode: 1205,
			},
			{
				name: "rollback_failure_blocks_release", execErr: &mysql.MySQLError{Number: 1205}, rollbackErr: errors.New("rb lost"),
				wantErr: ErrRollback, wantEffect: Unknown, wantAck: NotDue, wantPhase: "execute", wantCode: 1205,
			},
			{
				name: "commit_server_error_stays_unknown", commitErr: &mysql.MySQLError{Number: 1213, Message: "private commit"},
				wantErr: ErrCommitUnknown, wantEffect: Unknown, wantAck: NotDue, wantPhase: "commit", wantCode: 1213,
			},
			{
				name: "release_hook_error_freezes_with_err_receipt", execErr: &mysql.MySQLError{Number: 1205}, releaseErr: errors.New("ledger down"),
				wantErr: ErrReceipt, wantEffect: RolledBack, wantAck: Unconfirmed, wantPhase: "execute", wantCode: 1205, wantRelCall: 1,
			},
			{
				name: "release_hook_panic_freezes_with_err_receipt", execErr: &mysql.MySQLError{Number: 1205}, releasePan: true,
				wantErr: ErrReceipt, wantEffect: RolledBack, wantAck: Unconfirmed, wantPhase: "execute", wantCode: 1205, wantRelCall: 1,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f, _, _ := newMySQLSerialRecoveryFixture(t, 4, 2)
				makeMySQLSerialScript(t, f, 4, nil, func(_ int, n int64) (driver.Result, error) {
					if tc.execErr != nil {
						return nil, tc.execErr
					}
					return driver.RowsAffected(n), nil
				}, func() error { return tc.commitErr }, func() error { return tc.rollbackErr })
				relCalls := 0
				f.hooks.ReleaseLockWait = func(context.Context, Batch, BatchDiagnostic) error {
					relCalls++
					if tc.releasePan {
						panic("private panic text")
					}
					return tc.releaseErr
				}
				runner := f.create().(*mysqlRun)
				runner.lockWait.backoffBase = time.Millisecond
				out, err := runner.Run(context.Background())
				if !errors.Is(err, tc.wantErr) || strings.Contains(err.Error(), "private") {
					t.Fatalf("err=%v want=%v", err, tc.wantErr)
				}
				if out.Effect != tc.wantEffect || out.Ack != tc.wantAck || out.Phase != tc.wantPhase || relCalls != tc.wantRelCall {
					t.Fatalf("out=%+v relCalls=%d", out, relCalls)
				}
				if out.Diagnostic == nil || out.Diagnostic.ErrorNumber != tc.wantCode {
					t.Fatalf("diagnostic=%+v want code=%d", out.Diagnostic, tc.wantCode)
				}
			})
		}
	})

	t.Run("cancel_during_release_stops_cleanly_in_backoff", func(t *testing.T) {
		f, _, _ := newMySQLSerialRecoveryFixture(t, 4, 2)
		makeMySQLSerialScript(t, f, 4, nil, func(_ int, _ int64) (driver.Result, error) {
			return nil, &mysql.MySQLError{Number: 1205}
		}, nil, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		f.hooks.ReleaseLockWait = func(context.Context, Batch, BatchDiagnostic) error {
			cancel()
			return nil
		}
		runner := f.create().(*mysqlRun)
		runner.lockWait.backoffBase = 50 * time.Millisecond
		out, err := runner.Run(ctx)
		if !errors.Is(err, context.Canceled) || out.Reason != oak.ControlledCanceled || out.Ack != Durable || out.Phase != "backoff" || out.NextNumber != 2 || f.deletes != 1 {
			t.Fatalf("out=%+v err=%v deletes=%d", out, err, f.deletes)
		}
	})
}

func TestMySQLPartitionLockWaitRecoveryPerPartition(t *testing.T) {
	ctx := context.Background()
	var eng MySQLPartitionEngine
	var lockOwner driver.Value
	inTx := false
	execCalls := 0
	var partPageLimits []string

	base := newMySQL80PartitionScript(
		[][]driver.Value{
			{"p2025Q1", "RANGE", "TO_DAYS(`created_at`)", nil},
			{"p2025Q2", "RANGE", "TO_DAYS(`created_at`)", nil},
		},
		[][]driver.Value{
			{"app/events#p#p2025q1", int64(1101)},
			{"app/events#p#p2025q2", int64(1102)},
		},
		nil,
	)
	baseQuery := base.query
	script := &mysqlScript{
		begin:    func() error { inTx = true; return nil },
		commit:   func() error { inTx = false; return nil },
		rollback: func() error { inTx = false; return nil },
		query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
			switch {
			case q == sessionOwnerSQL:
				return mysqlRows("owner", []driver.Value{lockOwner}), nil
			case strings.HasPrefix(q, "SELECT GET_LOCK"):
				lockOwner = int64(42)
				return mysqlRows("ok", []driver.Value{int64(1)}), nil
			case strings.Contains(q, "LIMIT 0 FOR UPDATE"):
				return mysqlRows("id"), nil
			case strings.HasSuffix(q, "FOR UPDATE"):
				var data [][]driver.Value
				for i := 0; i < len(a)-1; i += 2 {
					data = append(data, []driver.Value{a[i].Value, a[i+1].Value})
				}
				return mysqlRows("id,created_at", data...), nil
			case strings.HasPrefix(q, "SELECT `created_at`, `id`"):
				part := "p2025Q1"
				baseID := int64(1)
				if strings.Contains(q, "`p2025Q2`") {
					part = "p2025Q2"
					baseID = 101
				}
				after := baseID - 1
				if len(a) > 2 {
					after = a[3].Value.(int64)
				}
				limit := int(a[len(a)-1].Value.(int64))
				partPageLimits = append(partPageLimits, fmt.Sprintf("%s:%d", part, limit))
				var data [][]driver.Value
				for id := after + 1; id < baseID+4 && len(data) < limit; id++ {
					data = append(data, []driver.Value{[]byte("2025-06-01 00:00:00"), id})
				}
				return mysqlRows("created_at,id", data...), nil
			default:
				return baseQuery(q, a)
			}
		},
		exec: func(q string, a []driver.NamedValue) (driver.Result, error) {
			if !inTx {
				t.Error("delete outside tx")
			}
			execCalls++
			if execCalls == 1 && strings.Contains(q, "`p2025Q1`") {
				return nil, &mysql.MySQLError{Number: 3024, Message: "private partition timeout"}
			}
			return driver.RowsAffected(a[len(a)-1].Value.(int64)), nil
		},
	}

	conn := newScriptConn(t, script)
	plan, err := eng.Plan(ctx, conn, partTestSpec(), CountRequest{Cap: 100, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("Plan failed: %v", err)
	}
	writer, err := eng.Acquire(ctx, conn, plan.Spec.Target, "yg_part_lock")
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	var releasedParts []string
	var receiptNums []int
	hooks := MySQLHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(_ context.Context, rc Receipt) error {
			receiptNums = append(receiptNums, rc.Number)
			return nil
		},
		ReleaseLockWait: func(_ context.Context, b Batch, d BatchDiagnostic) error {
			if !d.Registered || d.ErrorNumber != 3024 || d.Phase != "execute" {
				t.Errorf("unexpected partition diag: %+v", d)
			}
			releasedParts = append(releasedParts, b.Next.Partition)
			return nil
		},
	}
	req := MySQLPartitionRequest{
		Lag:        LagAdmission{Mode: LagConfirmedEmpty, EvidenceRef: "ev", PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true},
		Binding:    Binding{TaskID: "t", RunID: "r", UnitID: "u", ApprovedDigest: plan.Digest, Epoch: 1},
		Plan:       plan,
		Writer:     writer,
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 4, RowsPerSec: 10000, Statement: 3 * time.Second, Receipt: time.Second},
		NextNumber: 1,
	}
	runner, err := eng.NewRun(ctx, conn, req, hooks)
	if err != nil {
		t.Fatalf("NewRun failed: %v", err)
	}
	pr := runner.(*mysqlPartitionRun)
	pr.lockWait.backoffBase = time.Millisecond
	out, err := pr.Run(ctx)
	if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 8 || out.Batches != 3 || out.NextNumber != 5 {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	if !slices.Equal(releasedParts, []string{"p2025Q1"}) || !slices.Equal(receiptNums, []int{2, 3, 4}) {
		t.Fatalf("released=%v receipts=%v", releasedParts, receiptNums)
	}
	// p2025Q1 halves 4 -> 2, 2, 2(empty); p2025Q2 starts fresh at full 4!
	if !slices.Equal(partPageLimits, []string{"p2025Q1:4", "p2025Q1:2", "p2025Q1:2", "p2025Q1:2", "p2025Q2:4", "p2025Q2:4"}) {
		t.Fatalf("expected per-partition batch sizing, got %v", partPageLimits)
	}
}

func TestPrimaryScanLockWaitOrderingAndSafety(t *testing.T) {
	t.Run("execute_1205_releases_intent_before_primary_rollback_and_resumes_same_segment", func(t *testing.T) {
		f := newPrimaryFixture(t)
		f.request.Scan.Span = 4
		f.request.Scan.Rows = 16
		f.request.Remaining.BatchSize = 2
		execCalls := 0
		var order []string

		f.conn = newScriptConn(t, &mysqlScript{
			query: f.primaryQuery,
			begin: func() error { f.inTx = true; f.writing = false; return nil },
			exec: func(q string, a []driver.NamedValue) (driver.Result, error) {
				f.writing = true
				execCalls++
				if execCalls == 1 {
					return nil, &mysql.MySQLError{Number: 1205, Message: "private primary wait"}
				}
				return f.exec(q, a)
			},
			commit:   func() error { f.inTx = false; return nil },
			rollback: func() error { f.inTx = false; return nil },
		})
		origSave := f.callbacks.Save
		f.callbacks.Save = func(ctx context.Context, e PrimaryEvent) error {
			order = append(order, "save:"+e.Phase)
			return origSave(ctx, e)
		}
		origAfter := f.callbacks.AfterCommit
		f.callbacks.AfterCommit = func(ctx context.Context, rc Receipt) error {
			order = append(order, fmt.Sprintf("commit:%d", rc.Number))
			return origAfter(ctx, rc)
		}
		f.callbacks.ReleaseLockWait = func(_ context.Context, b Batch, d BatchDiagnostic) error {
			if !f.saved.Pending {
				t.Error("PrimaryIntent must still be Pending=true until ReleaseLockWait succeeds")
			}
			if !d.Registered || d.Phase != "execute" || d.ErrorNumber != 1205 || b.Number != 1 {
				t.Errorf("unexpected primary release: b=%+v d=%+v", b, d)
			}
			order = append(order, fmt.Sprintf("release:%d", b.Number))
			return nil
		}

		runner := f.runner().(*primaryRun)
		runner.lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 2 || out.Batches != 2 || out.NextNumber != 4 || !f.saved.Complete || f.saved.Pending {
			t.Fatalf("out=%+v saved=%+v err=%v order=%v", out, f.saved, err, order)
		}
		// Must release registered intent BEFORE clearing PrimaryIntent Pending via PrimaryRollback.
		wantPrefix := []string{"save:primary_scan_advance", "save:primary_scan_intent", "release:1", "save:primary_scan_rollback", "save:primary_scan_intent", "commit:2"}
		if len(order) < len(wantPrefix) || !slices.Equal(order[:len(wantPrefix)], wantPrefix) {
			t.Fatalf("unexpected ordering: %v", order)
		}
	})

	t.Run("release_hook_failure_keeps_primary_intent_pending", func(t *testing.T) {
		f := newPrimaryFixture(t)
		f.request.Scan.Span = 4
		f.request.Scan.Rows = 16
		f.conn = newScriptConn(t, &mysqlScript{
			query: f.primaryQuery,
			begin: func() error { f.inTx = true; f.writing = false; return nil },
			exec: func(q string, a []driver.NamedValue) (driver.Result, error) {
				f.writing = true
				return nil, &mysql.MySQLError{Number: 1205}
			},
			commit:   func() error { f.inTx = false; return nil },
			rollback: func() error { f.inTx = false; return nil },
		})
		f.callbacks.ReleaseLockWait = func(context.Context, Batch, BatchDiagnostic) error {
			return errors.New("ledger write failed")
		}
		runner := f.runner().(*primaryRun)
		runner.lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if !errors.Is(err, ErrReceipt) || out.Ack != Unconfirmed || !f.saved.Pending {
			t.Fatalf("expected Pending=true and ErrReceipt, got out=%+v saved=%+v err=%v", out, f.saved, err)
		}
		if slices.Contains(f.phases, PrimaryRollback) {
			t.Fatalf("PrimaryRollback must not run when ReleaseLockWait failed: %v", f.phases)
		}
	})

	t.Run("lock_1205_runs_primary_rollback_before_release_and_preserves_batch_number", func(t *testing.T) {
		f := newPrimaryFixture(t)
		f.request.Scan.Span = 4
		f.request.Scan.Rows = 16
		f.request.Remaining.BatchSize = 2
		lockCalls := 0
		var order []string
		f.conn = newScriptConn(t, &mysqlScript{
			query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
				if strings.HasSuffix(q, "FOR UPDATE") && !strings.Contains(q, "LIMIT 0 FOR UPDATE") {
					lockCalls++
					if lockCalls == 1 {
						return nil, &mysql.MySQLError{Number: 1205, Message: "private lock"}
					}
				}
				return f.primaryQuery(q, a)
			},
			begin:    func() error { f.inTx = true; f.writing = false; return nil },
			exec:     func(q string, a []driver.NamedValue) (driver.Result, error) { f.writing = true; return f.exec(q, a) },
			commit:   func() error { f.inTx = false; return nil },
			rollback: func() error { f.inTx = false; return nil },
		})
		origSave := f.callbacks.Save
		f.callbacks.Save = func(ctx context.Context, e PrimaryEvent) error {
			order = append(order, "save:"+e.Phase)
			return origSave(ctx, e)
		}
		f.callbacks.ReleaseLockWait = func(_ context.Context, b Batch, d BatchDiagnostic) error {
			if f.saved.Pending {
				t.Error("lock-phase failure should clear PrimaryIntent before calling ReleaseLockWait")
			}
			if d.Registered || d.Phase != "lock" || d.ErrorNumber != 1205 || b.Number != 1 {
				t.Errorf("unexpected lock release: b=%+v d=%+v", b, d)
			}
			order = append(order, fmt.Sprintf("release_lock:%d", b.Number))
			return nil
		}
		runner := f.runner().(*primaryRun)
		runner.lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if err != nil || out.ConfirmedRows != 2 || out.Batches != 2 || out.NextNumber != 3 {
			t.Fatalf("out=%+v err=%v order=%v", out, err, order)
		}
		wantPrefix := []string{"save:primary_scan_advance", "save:primary_scan_intent", "save:primary_scan_rollback", "release_lock:1", "save:primary_scan_intent"}
		if len(order) < len(wantPrefix) || !slices.Equal(order[:len(wantPrefix)], wantPrefix) {
			t.Fatalf("unexpected ordering: %v", order)
		}
	})
}

func TestTiDBLockWaitRecoveryAndCommitUnknown(t *testing.T) {
	t.Run("lock_8028_and_execute_9007_recover_cleanly", func(t *testing.T) {
		f := newTiDBFixture(t)
		f.single = true
		f.highID = "4"
		f.pages = [][][]driver.Value{{{int64(1)}, {int64(2)}}, {{int64(1)}}, {{int64(1)}}, {{int64(2)}}, {{int64(3)}}, {{int64(4)}}, {}}
		f.locked = f.pages
		lockCalls := 0
		delCalls := 0
		var readLimits []int64
		f.conn = newScriptConn(t, &mysqlScript{
			query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.HasSuffix(q, "FOR UPDATE"):
					lockCalls++
					if lockCalls == 1 {
						return nil, &mysql.MySQLError{Number: 8028, Message: "private schema expired"}
					}
					var data [][]driver.Value
					for _, arg := range a[:len(a)-1] {
						data = append(data, []driver.Value{arg.Value})
					}
					return mysqlRows("id", data...), nil
				case strings.HasPrefix(q, "SELECT /*+ MAX_EXECUTION_TIME(3000) */ ") && len(a) > 0:
					limit := a[len(a)-1].Value.(int64)
					readLimits = append(readLimits, limit)
					after := int64(0)
					if strings.Contains(q, "AND `id` > ?") {
						after = a[1].Value.(int64)
					}
					var data [][]driver.Value
					for id := after + 1; id <= 4 && int64(len(data)) < limit; id++ {
						data = append(data, []driver.Value{id})
					}
					return mysqlRows("id", data...), nil
				default:
					return f.query(q, a)
				}
			},
			exec: func(q string, a []driver.NamedValue) (driver.Result, error) {
				delCalls++
				if delCalls == 1 {
					return nil, &mysql.MySQLError{Number: 9007, Message: "private write conflict"}
				}
				return driver.RowsAffected(a[len(a)-1].Value.(int64)), nil
			},
			begin:    func() error { f.trx = true; return nil },
			commit:   func() error { f.trx = false; f.commits++; return nil },
			rollback: func() error { f.trx = false; f.rollbacks++; return nil },
		})
		if err := f.setup(); err != nil {
			t.Fatal(err)
		}
		f.req.Remaining.BatchSize = 4
		f.req.Remaining.Rows = nil
		var released []BatchDiagnostic
		var receiptNums []int
		f.hooks.AfterCommit = func(_ context.Context, rc Receipt) error {
			f.receipts++
			receiptNums = append(receiptNums, rc.Number)
			return nil
		}
		f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d BatchDiagnostic) error {
			released = append(released, d)
			return nil
		}
		runner := f.runner().(*tidbRun)
		runner.lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 4 || out.Batches != 4 || out.NextNumber != 6 || out.Diagnostic != nil {
			t.Fatalf("out=%+v err=%v", out, err)
		}
		if len(released) != 2 || released[0].Phase != "lock" || released[0].Registered || released[0].ErrorNumber != 8028 ||
			released[1].Phase != "execute" || !released[1].Registered || released[1].ErrorNumber != 9007 {
			t.Fatalf("unexpected releases: %+v", released)
		}
		// Batch size halves 4 -> 2 (after lock 8028) -> 1 (after execute 9007), then 4 commits of 1 row each (#2..#5).
		if !slices.Equal(receiptNums, []int{2, 3, 4, 5}) || !slices.Equal(readLimits, []int64{4, 2, 1, 1, 1, 1}) {
			t.Fatalf("receipts=%v readLimits=%v", receiptNums, readLimits)
		}
	})

	t.Run("commit_9007_never_retries_and_preserves_sanitized_diagnostic", func(t *testing.T) {
		f := newTiDBFixture(t)
		f.conn = newScriptConn(t, &mysqlScript{
			query: f.query,
			exec:  f.exec,
			begin: func() error { f.trx = true; return nil },
			commit: func() error {
				f.trx = false
				f.commits++
				return &mysql.MySQLError{Number: 9007, Message: "private commit conflict"}
			},
			rollback: func() error { f.trx = false; f.rollbacks++; return nil },
		})
		if err := f.setup(); err != nil {
			t.Fatal(err)
		}
		relCalls := 0
		f.hooks.ReleaseLockWait = func(context.Context, Batch, BatchDiagnostic) error {
			relCalls++
			return nil
		}
		runner := f.runner().(*tidbRun)
		runner.lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if !errors.Is(err, ErrCommitUnknown) || strings.Contains(err.Error(), "private") {
			t.Fatalf("err=%v", err)
		}
		if relCalls != 0 || out.Effect != Unknown || out.Reason != oak.ControlledUnknown || out.Phase != "commit" {
			t.Fatalf("out=%+v relCalls=%d", out, relCalls)
		}
		if out.Diagnostic == nil || out.Diagnostic.Phase != "commit" || out.Diagnostic.Kind != "server" || out.Diagnostic.ErrorNumber != 9007 || !out.Diagnostic.Registered {
			t.Fatalf("diagnostic=%+v", out.Diagnostic)
		}
	})
}
