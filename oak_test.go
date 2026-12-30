package oak

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SisyphusSQ/go-oak-chunk/v3/conf"
	"github.com/SisyphusSQ/go-oak-chunk/v3/mysql"
	"github.com/SisyphusSQ/go-oak-chunk/v3/task"
)

type executorDBPlan struct {
	blockBeginUntilCancel bool
	firstExecErr          error
	execErr               error
	commitErr             error
	execStarted           chan struct{}
	rowsAffected          int64
}

type executorTxState struct {
	commitCalls   int
	rollbackCalls int
}

type executorDriverState struct {
	mu sync.Mutex

	plan executorDBPlan

	beginCalls int
	executed   []string
	txs        []*executorTxState
	beginCh    chan struct{}
}

type executorFakeDriver struct {
	state *executorDriverState
}

type executorFakeConn struct {
	state *executorDriverState
}

type executorFakeTx struct {
	state   *executorDriverState
	txState *executorTxState
}

var executorDriverSeq atomic.Int64

func (d *executorFakeDriver) Open(_ string) (driver.Conn, error) {
	return &executorFakeConn{state: d.state}, nil
}

func (c *executorFakeConn) Prepare(_ string) (driver.Stmt, error) {
	return nil, errors.New("prepare is not implemented in executor fake conn")
}

func (c *executorFakeConn) Close() error {
	return nil
}

func (c *executorFakeConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.executed = append(c.state.executed, query)
	if len(args) != 0 {
		return nil, fmt.Errorf("unexpected bound arguments: %v", args)
	}
	if started := c.state.plan.execStarted; started != nil {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if len(c.state.executed) == 1 && c.state.plan.firstExecErr != nil {
		return nil, c.state.plan.firstExecErr
	}
	if c.state.plan.execErr != nil {
		return nil, c.state.plan.execErr
	}
	return driver.RowsAffected(c.state.plan.rowsAffected), nil
}

func (c *executorFakeConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *executorFakeConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	c.state.mu.Lock()
	c.state.beginCalls++
	c.state.mu.Unlock()

	select {
	case c.state.beginCh <- struct{}{}:
	default:
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	if c.state.plan.blockBeginUntilCancel {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	txState := &executorTxState{}
	c.state.mu.Lock()
	c.state.txs = append(c.state.txs, txState)
	c.state.mu.Unlock()
	return &executorFakeTx{state: c.state, txState: txState}, nil
}

func (tx *executorFakeTx) Commit() error {
	tx.state.mu.Lock()
	tx.txState.commitCalls++
	tx.state.mu.Unlock()
	return tx.state.plan.commitErr
}

func (tx *executorFakeTx) Rollback() error {
	tx.state.mu.Lock()
	tx.txState.rollbackCalls++
	tx.state.mu.Unlock()
	return nil
}

func newExecutorTestDB(t *testing.T, plan executorDBPlan) (*sql.DB, *executorDriverState) {
	t.Helper()

	state := &executorDriverState{
		plan:    plan,
		beginCh: make(chan struct{}, 16),
	}
	driverName := fmt.Sprintf("executor_fake_driver_%d", executorDriverSeq.Add(1))
	sql.Register(driverName, &executorFakeDriver{state: state})

	db, err := sql.Open(driverName, "executor-test")
	if err != nil {
		t.Fatalf("open fake db failed: %v", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db, state
}

func newExecutorForTest(db *sql.DB) *Executor {
	cfg := &conf.Config{
		ChunkSize:    0,
		ExecuteQuery: "DELETE FROM t WHERE id > 0",
		Database:     "test_db",
		NoSlaves:     true,
	}

	w := &mysql.Writer{
		MysqlClient:   db,
		ExecuteSQL:    "DELETE FROM `t` WHERE (id > 0)",
		ChunkSize:     0,
		TxnSize:       10,
		ProducerQueue: make(chan *mysql.Producer, 16),
		Database:      "test_db",
		Table:         "t",
	}
	w.SetCostTime(time.Millisecond)

	return &Executor{
		config:           cfg,
		rateLimiter:      task.NewRateLimiter(0, 0, 0, false),
		writer:           w,
		progressInterval: 20 * time.Millisecond,
	}
}

func TestExecutor_ChunkSizeZero(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		rows int64
	}{
		{"DELETE FROM `t` WHERE (id > 0)", 20},
		{"UPDATE `t` SET c = c + 1 WHERE (id > 0)", 3},
		{"DELETE FROM `t` WHERE (id < 0)", 0},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			db, state := newExecutorTestDB(t, executorDBPlan{rowsAffected: tc.rows})
			e := newExecutorForTest(db)
			e.config.ExecuteQuery = tc.sql
			e.writer.ExecuteSQL = tc.sql
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := e.Run(ctx); err != nil {
				t.Fatal(err)
			}
			state.mu.Lock()
			defer state.mu.Unlock()
			if len(state.executed) != 1 || state.executed[0] != tc.sql {
				t.Fatalf("executed %q, want exactly one %q", state.executed, tc.sql)
			}
			if len(state.txs) != 1 || state.txs[0].commitCalls != 1 || state.txs[0].rollbackCalls != 0 {
				t.Fatal("expected one transaction with one commit and no rollback")
			}
			if got := e.GetStatus(); !got.IsFinished || got.RowAffects != tc.rows {
				t.Fatalf("status = %+v, want finished with %d affected rows", got, tc.rows)
			}
		})
	}
}

func TestExecutor_ChunkSizeZeroExecError(t *testing.T) {
	want := errors.New("DML rejected")
	db, state := newExecutorTestDB(t, executorDBPlan{execErr: want})
	e := newExecutorForTest(db)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := e.Run(ctx); !errors.Is(err, want) {
		t.Fatalf("Run error = %v, want %v", err, want)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if len(state.executed) != 1 || len(state.txs) != 1 || state.txs[0].commitCalls != 0 || state.txs[0].rollbackCalls != 1 {
		t.Fatal("expected one failed execution and rollback without retry")
	}
}

func TestExecutor_ChunkSizeZeroRetryAndCommit(t *testing.T) {
	transient := errors.New("connection reset by peer")
	for _, tc := range []struct {
		name      string
		firstErr  error
		commitErr error
		attempts  int
	}{
		{"retry succeeds", transient, nil, 2},
		{"commit unknown", nil, transient, 1},
		{"retry commit unknown", transient, transient, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, state := newExecutorTestDB(t, executorDBPlan{
				firstExecErr: tc.firstErr, commitErr: tc.commitErr, rowsAffected: 4,
			})
			e := newExecutorForTest(db)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := e.Run(ctx); !errors.Is(err, tc.commitErr) {
				t.Fatalf("Run error = %v, want %v", err, tc.commitErr)
			}
			state.mu.Lock()
			defer state.mu.Unlock()
			if len(state.txs) != tc.attempts || len(state.executed) != tc.attempts {
				t.Fatalf("transactions=%d executions=%d, want %d each", len(state.txs), len(state.executed), tc.attempts)
			}
			if tc.firstErr != nil && state.txs[0].rollbackCalls != 1 {
				t.Fatal("first attempt was not rolled back")
			}
			if state.txs[tc.attempts-1].commitCalls != 1 {
				t.Fatal("expected a single commit attempt")
			}
			wantRows := int64(4)
			if tc.commitErr != nil {
				wantRows = 0
			}
			if got := e.GetStatus(); got.IsFinished != (tc.commitErr == nil) || got.RowAffects != wantRows {
				t.Fatalf("unexpected status after commit: %+v", got)
			}
		})
	}
}

func TestExecutor_ChunkSizeZeroCancelDuringExec(t *testing.T) {
	started := make(chan struct{})
	db, _ := newExecutorTestDB(t, executorDBPlan{execStarted: started})
	e := newExecutorForTest(db)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()
	select {
	case <-started:
		e.Stop()
	case <-ctx.Done():
		t.Fatal("execution did not start")
	}
	if err := <-done; !errors.Is(err, task.ErrExecutionStopped) {
		t.Fatalf("cancel during execution: %v", err)
	}
	if got := e.GetStatus(); got.IsFinished || got.RowAffects != 0 {
		t.Fatalf("canceled statement reported success: %+v", got)
	}
}

func TestExecutor_RangeDryRun(t *testing.T) {
	for _, size := range []int64{0, 1000} {
		t.Run(fmt.Sprintf("chunk-size=%d", size), func(t *testing.T) {
			db, state := newExecutorTestDB(t, executorDBPlan{})
			e := newExecutorForTest(db)
			e.config.ChunkSize, e.writer.ChunkSize = size, size
			WithDryRun(true)(e)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := e.Run(ctx); err != nil {
				t.Fatal(err)
			}
			state.mu.Lock()
			defer state.mu.Unlock()
			if state.beginCalls != 0 || len(state.executed) != 0 {
				t.Fatalf("dry-run began %d transactions and executed %q", state.beginCalls, state.executed)
			}
			if got := e.GetStatus(); !got.IsFinished || got.RowAffects != 0 {
				t.Fatalf("dry-run status = %+v", got)
			}
		})
	}
}

func TestExecutor_RunReuseBehavior(t *testing.T) {
	db, _ := newExecutorTestDB(t, executorDBPlan{})
	executor := newExecutorForTest(db)

	ctx1, cancel1 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel1()
	if err := executor.Run(ctx1); err != nil {
		t.Fatalf("first run should succeed, got err: %v", err)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	err := executor.Run(ctx2)
	if err == nil {
		t.Fatal("second run should be rejected, got nil error")
	}
	if !errors.Is(err, ErrExecutorAlreadyRun) {
		t.Fatalf("second run should return ErrExecutorAlreadyRun, got: %v", err)
	}
}

func TestExecutor_RunReuseBehavior_FirstRunCanceledStillOneShot(t *testing.T) {
	db, state := newExecutorTestDB(t, executorDBPlan{blockBeginUntilCancel: true})
	executor := newExecutorForTest(db)

	runCtx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- executor.Run(runCtx)
	}()

	select {
	case <-state.beginCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting first BeginTx")
	}
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, task.ErrExecutionStopped) {
			t.Fatalf("first run should return task.ErrExecutionStopped after cancel, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting first run cancel result")
	}

	err := executor.Run(context.Background())
	if !errors.Is(err, ErrExecutorAlreadyRun) {
		t.Fatalf("second run after canceled first run should return ErrExecutorAlreadyRun, got: %v", err)
	}
}

func TestExecutor_StopAndCancelSemantics(t *testing.T) {
	tests := []struct {
		name  string
		runFn func(t *testing.T, e *Executor, s *executorDriverState)
	}{
		{
			name: "stop_without_active_run_is_idempotent",
			runFn: func(t *testing.T, e *Executor, _ *executorDriverState) {
				t.Helper()
				e.Stop()
				e.Stop()
			},
		},
		{
			name: "parent_context_canceled_returns_stopped_error",
			runFn: func(t *testing.T, e *Executor, _ *executorDriverState) {
				t.Helper()
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				err := e.Run(ctx)
				if !errors.Is(err, task.ErrExecutionStopped) {
					t.Fatalf("expected task.ErrExecutionStopped, got %v", err)
				}
			},
		},
		{
			name: "stop_during_run_returns_stopped_error",
			runFn: func(t *testing.T, e *Executor, s *executorDriverState) {
				t.Helper()
				errCh := make(chan error, 1)
				go func() {
					errCh <- e.Run(context.Background())
				}()

				select {
				case <-s.beginCh:
				case <-time.After(2 * time.Second):
					t.Fatal("timeout waiting writer BeginTx")
				}

				e.Stop()

				select {
				case err := <-errCh:
					if !errors.Is(err, task.ErrExecutionStopped) {
						t.Fatalf("expected task.ErrExecutionStopped after Stop, got %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("timeout waiting run result after Stop")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan := executorDBPlan{}
			if tt.name == "stop_during_run_returns_stopped_error" {
				plan.blockBeginUntilCancel = true
			}
			db, state := newExecutorTestDB(t, plan)
			tt.runFn(t, newExecutorForTest(db), state)
		})
	}
}
