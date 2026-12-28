package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

const (
	serialLockWaitMaxConsecutive = 3
	serialLockWaitMaxTotal       = 12
	serialLockWaitBackoffBase    = 250 * time.Millisecond
)

// BatchDiagnostic carries sanitized, structured failure classification for one
// serial batch attempt (lock, execute, guard, rows_affected, or commit). It never
// contains raw SQL, row values, or driver error text, and never by itself
// authorizes replay or release.
type BatchDiagnostic struct {
	Phase       string        `json:"phase,omitempty"`
	Kind        string        `json:"kind,omitempty"`
	ErrorNumber uint16        `json:"errorNumber,omitempty"`
	Registered  bool          `json:"registered,omitempty"`
	Before      time.Duration `json:"before,omitempty"`
	Elapsed     time.Duration `json:"elapsed,omitempty"`
}

// SupportsSerialLockWaitRecoveryV1 advertises sanitized BatchDiagnostic
// reporting and optional ReleaseLockWait / ReleaseTerminalLockWait hooks for
// serial periodic runners. Consumers must not infer this from module version.
func (MySQLEngine) SupportsSerialLockWaitRecoveryV1() bool          { return true }
func (MySQLPartitionEngine) SupportsSerialLockWaitRecoveryV1() bool { return true }
func (PrimaryEngine) SupportsSerialLockWaitRecoveryV1() bool        { return true }
func (TiDBEngine) SupportsSerialLockWaitRecoveryV1() bool           { return true }

// directServerErrorNumber extracts the MySQL/TiDB protocol number ONLY from a
// direct *mysql.MySQLError. A wrapped or joined error can carry cancellation or
// another cause and is never actionable for in-runner retry.
func directServerErrorNumber(err error) uint16 {
	direct, ok := err.(*mysql.MySQLError)
	if !ok || direct == nil {
		return 0
	}
	return direct.Number
}

// classifyBatchDiagnostic classifies a single lock, execute, rows_affected, or
// commit failure into a bounded, redacted structure. Never return or wrap raw
// driver error text.
func classifyBatchDiagnostic(phase string, cause error, ctx context.Context, registered bool, before, elapsed time.Duration) BatchDiagnostic {
	d := BatchDiagnostic{
		Phase:      phase,
		Kind:       phase,
		Registered: registered,
		Before:     before,
		Elapsed:    elapsed,
	}
	if d.Kind == "" {
		d.Kind = "execute"
	}
	if cause == nil {
		return d
	}
	var server *mysql.MySQLError
	var network net.Error
	switch {
	case errors.Is(cause, ErrPartialBatch):
		d.Kind = "partial_batch"
	case errors.As(cause, &server) && server != nil && server.Number != 0:
		d.Kind, d.ErrorNumber = "server", server.Number
	case errors.Is(cause, context.DeadlineExceeded), ctx != nil && errors.Is(ctx.Err(), context.DeadlineExceeded):
		d.Kind = "deadline"
	case errors.Is(cause, context.Canceled), ctx != nil && errors.Is(ctx.Err(), context.Canceled):
		d.Kind = "canceled"
	case errors.Is(cause, sql.ErrTxDone):
		d.Kind = "transaction_done"
	case errors.Is(cause, sql.ErrConnDone), errors.Is(cause, driver.ErrBadConn), errors.Is(cause, mysql.ErrInvalidConn):
		d.Kind = "connection_lost"
	case errors.Is(cause, io.EOF), errors.Is(cause, io.ErrUnexpectedEOF):
		d.Kind = "incomplete_response"
	case errors.As(cause, &network) && network.Timeout():
		d.Kind = "timeout"
	}
	return d
}

// isMySQLRetryableError restricts in-runner MySQL recovery to transient
// lock-wait, deadlock, and MAX_EXECUTION_TIME server rejections.
func isMySQLRetryableError(n uint16) bool {
	switch n {
	case 1205, 1213, 3024:
		return true
	default:
		return false
	}
}

// isTiDBRetryableError restricts in-runner TiDB recovery to transient
// lock-wait, deadlock, statement timeout, write conflict, and info-schema
// refresh errors before COMMIT. Structure drift is still re-checked on retry.
func isTiDBRetryableError(n uint16) bool {
	switch n {
	case 1205, 1213, 3024, 9007, 8022, 8028:
		return true
	default:
		return false
	}
}

type serialLockWaitScope struct {
	attempts int
	size     int
	stable   int
}

type serialLockWaitState struct {
	releaseTiDBGuard func(context.Context, Batch, BatchDiagnostic) error
	isRetryable      func(uint16) bool
	backoffBase      time.Duration
	total            int
	streak           int
	consecutiveHit   bool
	totalHit         bool
	scopes           map[string]*serialLockWaitScope
}

func newSerialLockWaitState(isRetryable func(uint16) bool) *serialLockWaitState {
	return &serialLockWaitState{
		isRetryable: isRetryable,
		backoffBase: serialLockWaitBackoffBase,
	}
}

func (s *serialLockWaitState) limit(scope string, maxBatchSize int) int {
	if s == nil {
		return maxBatchSize
	}
	if p := s.scopes[scope]; p != nil && p.size > 0 {
		return min(maxBatchSize, p.size)
	}
	return maxBatchSize
}

func (s *serialLockWaitState) canRetry() bool {
	if s == nil {
		return false
	}
	return s.streak < serialLockWaitMaxConsecutive && s.total < serialLockWaitMaxTotal
}

func (s *serialLockWaitState) markExhausted() {
	if s == nil {
		return
	}
	if s.streak >= serialLockWaitMaxConsecutive {
		s.consecutiveHit = true
	}
	if s.total >= serialLockWaitMaxTotal {
		s.totalHit = true
	}
}

func (s *serialLockWaitState) recordCommit(scope string, maxBatchSize int) {
	if s == nil {
		return
	}
	s.streak = 0
	p := s.scopes[scope]
	if p == nil {
		return
	}
	p.attempts = 0
	if p.size > 0 && p.size < maxBatchSize {
		p.stable++
		if p.stable >= 10 {
			p.size = min(maxBatchSize, p.size*2)
			p.stable = 0
		}
	}
}

func (s *serialLockWaitState) recordWait(scope string, prevLimit int) time.Duration {
	if s.scopes == nil {
		s.scopes = make(map[string]*serialLockWaitScope)
	}
	p := s.scopes[scope]
	if p == nil {
		p = &serialLockWaitScope{}
		s.scopes[scope] = p
	}
	s.total++
	s.streak++
	p.attempts++
	p.stable = 0
	p.size = max(1, prevLimit/2)
	base := s.backoffBase
	if base <= 0 {
		base = serialLockWaitBackoffBase
	}
	mult := min(p.attempts, serialLockWaitMaxConsecutive)
	return time.Duration(mult) * base
}

func invokeSerialReleaseHook(ctx context.Context, receiptTimeout time.Duration, fn func(context.Context, Batch, BatchDiagnostic) error, b Batch, diag BatchDiagnostic) (err error) {
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), receiptTimeout)
	defer cancel()
	defer func() {
		if recover() != nil {
			err = ErrReceipt
		}
	}()
	if err = fn(op, copyBatch(b), diag); err != nil {
		return errors.Join(ErrReceipt, hookFailure{err})
	}
	if err = op.Err(); err != nil {
		return errors.Join(ErrReceipt, err)
	}
	return nil
}

func waitSerialBackoff(ctx, readCtx context.Context, delay time.Duration, checkTime func(context.Context) error) error {
	if delay <= 0 {
		if err := readCtx.Err(); err != nil {
			return readStopError(err, checkTime(ctx))
		}
		return checkTime(ctx)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return readStopError(ctx.Err(), checkTime(ctx))
	case <-readCtx.Done():
		return readStopError(readCtx.Err(), checkTime(ctx))
	case <-timer.C:
		return checkTime(ctx)
	}
}
