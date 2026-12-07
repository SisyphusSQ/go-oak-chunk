package oak

import (
	"context"
	"database/sql"
	"errors"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SisyphusSQ/go-oak-chunk/v3/replication"
)

// ControlledConfig is deliberately a typed DELETE plan, with no connection
// credentials, raw SQL, automatic discovery, retries, or strategy fallback.
type ControlledConfig struct {
	Schema, Table, TimeColumn string
	// CutoffUTC is an exclusive bound. A row is eligible only when
	// TimeColumn < CutoffUTC. Rows on that exact UTC second are kept.
	CutoffUTC                     time.Time
	BatchSize                     int
	MaxRows, RowsPerSec           int64
	MaxDuration, StatementTimeout time.Duration
}
type ControlledBatch struct {
	Number        int
	Limit         int
	CommittedRows int64
}
type ControlledReceipt struct {
	Number                      int
	AffectedRows, CommittedRows int64
}
type ControlledHooks struct {
	// BeforeBatch optionally prepares audit/metadata using the run deadline.
	// It grants no write authority: BeforeStatement still gates each DELETE.
	BeforeBatch     func(context.Context, ControlledBatch) error
	BeforeStatement func(context.Context, ControlledBatch) error
	AfterCommit     func(context.Context, ControlledReceipt) error
}
type ControlledReason string

const (
	ControlledExhausted     ControlledReason = "exhausted"
	ControlledBudgetReached ControlledReason = "budget_reached"
	ControlledCanceled      ControlledReason = "canceled"
	ControlledTimeout       ControlledReason = "timeout"
	ControlledGuardDenied   ControlledReason = "guard_denied"
	ControlledFailed        ControlledReason = "failed"
	ControlledUnknown       ControlledReason = "outcome_unknown"
)

type ControlledResult struct {
	CommittedRows  int64
	Batches        int
	Reason         ControlledReason
	Phase          string
	OutcomeUnknown bool
}

// ControlledExecutor borrows ONE caller-owned connection. Run uses it serially
// and never reconnects, changes its session settings, or closes it. The caller
// must hold its target advisory lock on this connection for the entire run.
// Stop requests cancellation; Wait confirms local Run completion only. Neither
// proves that a server-side statement has stopped after a transport failure.
type ControlledExecutor struct {
	conn             *sql.Conn
	cfg              ControlledConfig
	hooks            ControlledHooks
	started, stopped atomic.Bool
	mu               sync.Mutex
	cancel           context.CancelFunc
	done             chan struct{}
}

var controlledIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
var controlledInteger = regexp.MustCompile(`^-?(0|[1-9][0-9]*)$`)

func NewControlledExecutor(ctx context.Context, conn *sql.Conn, cfg ControlledConfig, hooks ControlledHooks) (*ControlledExecutor, error) {
	if ctx == nil || conn == nil || hooks.BeforeStatement == nil || hooks.AfterCommit == nil {
		return nil, errors.New("controlled execution requires context, connection and synchronous hooks")
	}
	_, offset := cfg.CutoffUTC.Zone()
	if !controlledIdentifier.MatchString(cfg.Schema) || !controlledIdentifier.MatchString(cfg.Table) || !controlledIdentifier.MatchString(cfg.TimeColumn) || cfg.TimeColumn == "id" || cfg.CutoffUTC.IsZero() || offset != 0 || cfg.CutoffUTC.Nanosecond() != 0 || cfg.BatchSize < 1 || cfg.BatchSize > 1000 || cfg.MaxRows < 1 || cfg.MaxRows > 1000000 || cfg.RowsPerSec < 1 || cfg.RowsPerSec > 10000 || cfg.MaxDuration <= 0 || cfg.MaxDuration > time.Hour || cfg.StatementTimeout <= 0 || cfg.StatementTimeout > 5*time.Second {
		return nil, errors.New("invalid controlled execution plan")
	}
	op, cancel := context.WithTimeout(ctx, min(cfg.StatementTimeout, cfg.MaxDuration))
	defer cancel()
	var schema, zone string
	if err := conn.QueryRowContext(op, "SELECT DATABASE(), @@session.time_zone").Scan(&schema, &zone); err != nil || schema != cfg.Schema || zone != "+00:00" {
		return nil, errors.New("controlled session identity or UTC setting unavailable")
	}
	if err := verifyControlledTable(op, conn, cfg); err != nil {
		return nil, err
	}
	return &ControlledExecutor{conn: conn, cfg: cfg, hooks: hooks, done: make(chan struct{})}, nil
}

// verifyControlledTable rejects shapes that make keyset pagination or
// transactional rollback unsafe: a non-InnoDB engine, a primary key that is
// not the single integer column id, or a cutoff column that is not datetime
// or timestamp. The caller still holds the advisory lock.
func verifyControlledTable(ctx context.Context, conn *sql.Conn, cfg ControlledConfig) error {
	const q = "SELECT c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_KEY, t.ENGINE " +
		"FROM information_schema.TABLES AS t " +
		"JOIN information_schema.COLUMNS AS c " +
		"ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND c.TABLE_NAME = t.TABLE_NAME " +
		"WHERE t.TABLE_SCHEMA = ? AND t.TABLE_NAME = ?"
	rows, err := conn.QueryContext(ctx, q, cfg.Schema, cfg.Table)
	if err != nil {
		return errors.New("controlled table metadata rejected")
	}
	defer rows.Close()
	var engine, pkName, idType, timeType string
	var pkCount int
	for rows.Next() {
		var name, dataType, columnKey, eng sql.NullString
		if rows.Scan(&name, &dataType, &columnKey, &eng) != nil || !name.Valid || !dataType.Valid || !eng.Valid {
			return errors.New("controlled table metadata rejected")
		}
		if engine == "" {
			engine = eng.String
		} else if !strings.EqualFold(engine, eng.String) {
			return errors.New("controlled table metadata rejected")
		}
		if strings.EqualFold(columnKey.String, "PRI") {
			pkCount++
			pkName = name.String
		}
		if strings.EqualFold(name.String, "id") {
			idType = dataType.String
		}
		if strings.EqualFold(name.String, cfg.TimeColumn) {
			timeType = dataType.String
		}
	}
	if rows.Err() != nil || pkCount != 1 || !strings.EqualFold(pkName, "id") || !strings.EqualFold(engine, "InnoDB") || !controlledIntegerType(idType) || !controlledTimeType(timeType) {
		return errors.New("controlled table metadata rejected")
	}
	return nil
}

func controlledIntegerType(dataType string) bool {
	switch strings.ToLower(dataType) {
	case "tinyint", "smallint", "mediumint", "int", "bigint":
		return true
	default:
		return false
	}
}

func controlledTimeType(dataType string) bool {
	switch strings.ToLower(dataType) {
	case "datetime", "timestamp":
		return true
	default:
		return false
	}
}

func (e *ControlledExecutor) Run(ctx context.Context) (result ControlledResult, err error) {
	if ctx == nil {
		return result, errors.New("controlled execution context required")
	}
	if !e.started.CompareAndSwap(false, true) {
		return result, ErrExecutorAlreadyRun
	}
	runCtx, cancel := context.WithTimeout(ctx, e.cfg.MaxDuration)
	e.mu.Lock()
	e.cancel = cancel
	e.mu.Unlock()
	defer func() {
		cancel()
		e.mu.Lock()
		e.cancel = nil
		e.mu.Unlock()
		if recover() != nil {
			result.Reason = ControlledUnknown
			result.Phase = "panic"
			result.OutcomeUnknown = true
			err = errors.New("controlled execution panic; reconciliation required")
		}
		close(e.done)
	}()
	if e.stopped.Load() {
		cancel()
	}
	lastID := ""
	for result.CommittedRows < e.cfg.MaxRows {
		if runCtx.Err() != nil {
			return e.contextFailure(result, runCtx)
		}
		batchStart := time.Now()
		limit := min(e.cfg.BatchSize, int(e.cfg.MaxRows-result.CommittedRows))
		op, stop := context.WithTimeout(runCtx, e.cfg.StatementTimeout)
		ids, readErr := e.selectIDs(op, lastID, limit)
		stop()
		if readErr != nil {
			if failed, failure, ok := e.contextOr(result, readErr, runCtx, "select"); ok {
				return failed, failure
			}
			return e.failure(result, ControlledFailed, "select", false)
		}
		if len(ids) == 0 {
			result.Reason = ControlledExhausted
			return result, nil
		}
		batch := ControlledBatch{Number: result.Batches + 1, Limit: limit, CommittedRows: result.CommittedRows}
		if e.hooks.BeforeBatch != nil {
			if prepareErr := e.hooks.BeforeBatch(runCtx, batch); prepareErr != nil {
				if failed, failure, ok := e.contextOr(result, prepareErr, runCtx, "prepare"); ok {
					return failed, failure
				}
				failed, failure := e.failure(result, ControlledGuardDenied, "prepare", false)
				if errors.Is(prepareErr, replication.ErrLagYield) {
					// Preserve the public sentinel without exposing the hook's error text.
					failure = errors.Join(failure, replication.ErrLagYield)
				}
				return failed, failure
			}
			if runCtx.Err() != nil {
				return e.contextFailure(result, runCtx)
			}
		}
		// Hooks are synchronous and cannot be skipped by a busy progress callback.
		op, stop = context.WithTimeout(runCtx, e.cfg.StatementTimeout)
		guardErr := e.hooks.BeforeStatement(op, batch)
		if guardErr != nil {
			stop()
			if reason, ok := controlledContextReason(guardErr); ok {
				return e.failure(result, reason, "guard", false)
			}
			return e.failure(result, ControlledGuardDenied, "guard", false)
		}
		// Do not issue a new time budget after an authorization check. A paused
		// owner must not resume with a stale check but a fresh write deadline.
		if op.Err() != nil {
			failed, failure := e.contextFailure(result, op)
			stop()
			return failed, failure
		}
		affected, phase, unknown, writeErr := e.deleteIDs(op, ids, limit)
		stop()
		if writeErr != nil {
			if !unknown {
				if reason, ok := controlledContextReason(writeErr); ok {
					return e.failure(result, reason, phase, false)
				}
			}
			reason := ControlledFailed
			if unknown {
				reason = ControlledUnknown
			}
			return e.failure(result, reason, phase, unknown)
		}
		result.CommittedRows += affected
		result.Batches++
		op, stop = context.WithTimeout(runCtx, e.cfg.StatementTimeout)
		receiptErr := e.hooks.AfterCommit(op, ControlledReceipt{Number: result.Batches, AffectedRows: affected, CommittedRows: result.CommittedRows})
		stop()
		if receiptErr != nil {
			return e.failure(result, ControlledFailed, "receipt", false)
		}
		lastID = ids[len(ids)-1]
		// The row budget is already satisfied. A rate-limit wait here can outlive
		// the run context and would report timeout or cancel for a finished delete.
		if result.CommittedRows >= e.cfg.MaxRows {
			break
		}
		interval := time.Duration(affected) * time.Second / time.Duration(e.cfg.RowsPerSec)
		remaining := interval - time.Since(batchStart)
		if remaining <= 0 {
			continue
		}
		timer := time.NewTimer(remaining)
		select {
		case <-runCtx.Done():
			timer.Stop()
			return e.contextFailure(result, runCtx)
		case <-timer.C:
		}
	}
	result.Reason = ControlledBudgetReached
	return result, nil
}

// cutoffArg is the approved UTC wall time. Bind a datetime literal rather than
// time.Time: go-sql-driver reformats time.Time in the DSN loc before sending,
// which moves the comparison off the UTC cutoff when loc is not UTC.
func (e *ControlledExecutor) cutoffArg() string {
	return e.cfg.CutoffUTC.UTC().Format("2006-01-02 15:04:05")
}

func (e *ControlledExecutor) selectIDs(ctx context.Context, last string, limit int) ([]string, error) {
	// Exclusive cutoff: TimeColumn < cutoff. Rows equal to that UTC second are kept.
	q := "SELECT `id` FROM `" + e.cfg.Schema + "`.`" + e.cfg.Table + "` WHERE `" + e.cfg.TimeColumn + "` < ?"
	args := []any{e.cutoffArg()}
	if last != "" {
		q += " AND `id` > ?"
		args = append(args, e.numericID(last))
	}
	q += " ORDER BY `id` LIMIT ?"
	args = append(args, limit)
	rows, err := e.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, controlledPublicErr(err, "controlled candidate read failed")
	}
	defer rows.Close()
	ids := make([]string, 0, limit)
	for rows.Next() {
		var id string
		if rows.Scan(&id) != nil || !e.validID(id) || len(ids) >= limit {
			return nil, errors.New("controlled candidate identity invalid")
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		return nil, controlledPublicErr(err, "controlled candidate read failed")
	}
	return ids, nil
}
func (e *ControlledExecutor) validID(id string) bool {
	if len(id) > 20 || !controlledInteger.MatchString(id) {
		return false
	}
	n, ok := new(big.Int).SetString(id, 10)
	if !ok {
		return false
	}
	minID := new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 63))
	maxID := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 64), big.NewInt(1))
	return n.Cmp(minID) >= 0 && n.Cmp(maxID) <= 0
}

// IDs are validated before reaching this conversion. Bind numeric values,
// including uint64's high bit, instead of relying on string/numeric coercion.
func (e *ControlledExecutor) numericID(id string) any {
	if value, err := strconv.ParseInt(id, 10, 64); err == nil {
		return value
	}
	value, _ := strconv.ParseUint(id, 10, 64)
	return value
}
func (e *ControlledExecutor) deleteIDs(ctx context.Context, ids []string, limit int) (int64, string, bool, error) {
	tx, err := e.conn.BeginTx(ctx, nil)
	if err != nil {
		if _, ok := controlledContextReason(err); ok {
			return 0, "begin", false, err
		}
		return 0, "begin", false, errors.New("controlled transaction unavailable")
	}
	defer func() { _ = tx.Rollback() }()
	args := []any{e.cutoffArg()}
	for _, id := range ids {
		args = append(args, e.numericID(id))
	}
	args = append(args, limit)
	// Same exclusive cutoff as the candidate read. LIMIT stops a bad IN list
	// from deleting more rows than this batch, but every selected id must match.
	q := "DELETE FROM `" + e.cfg.Schema + "`.`" + e.cfg.Table + "` WHERE `" + e.cfg.TimeColumn + "` < ? AND `id` IN (" + strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",") + ") LIMIT ?"
	res, err := tx.ExecContext(ctx, q, args...)
	if err != nil {
		return e.rollbackDelete(tx, "execute", err)
	}
	affected, err := res.RowsAffected()
	if err != nil || affected < 0 || affected > int64(limit) || affected > int64(len(ids)) {
		return e.rollbackDelete(tx, "rows_affected", errors.New("controlled affected rows unavailable"))
	}
	if affected != int64(len(ids)) {
		// Do not commit a partial id set. The caller retries from the start;
		// advancing the cursor would skip ids that are still eligible.
		return e.rollbackDelete(tx, "affected", errors.New("controlled delete affected unexpected rows"))
	}
	if err = tx.Commit(); err != nil {
		// database/sql returns a context error without sending COMMIT when the
		// statement context is already done. A successful ROLLBACK confirms that.
		// ErrTxDone here is not proof: Commit may already have marked the
		// transaction finished before the driver returned.
		if _, ok := controlledContextReason(err); ok && tx.Rollback() == nil {
			return 0, "commit", false, err
		}
		return 0, "commit", true, errors.New("controlled commit outcome unknown")
	}
	return affected, "commit", false, nil
}

func (e *ControlledExecutor) rollbackDelete(tx *sql.Tx, phase string, cause error) (int64, string, bool, error) {
	unknown := controlledRollbackUncertain(tx.Rollback())
	if unknown {
		return 0, phase, true, errors.New("controlled delete failed")
	}
	if _, ok := controlledContextReason(cause); ok {
		return 0, phase, false, cause
	}
	return 0, phase, false, errors.New("controlled delete failed")
}
func controlledContextReason(err error) (ControlledReason, bool) {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return ControlledTimeout, true
	case errors.Is(err, context.Canceled):
		return ControlledCanceled, true
	default:
		return "", false
	}
}

// controlledRollbackUncertain is false when ROLLBACK completed or the
// transaction was already finished (sql.ErrTxDone). A finished transaction
// here was rolled back by database/sql, not committed.
func controlledRollbackUncertain(err error) bool {
	return err != nil && !errors.Is(err, sql.ErrTxDone)
}

func controlledPublicErr(err error, fallback string) error {
	if _, ok := controlledContextReason(err); ok {
		return err
	}
	return errors.New(fallback)
}

func (e *ControlledExecutor) contextOr(r ControlledResult, err error, parent context.Context, phase string) (ControlledResult, error, bool) {
	if reason, ok := controlledContextReason(err); ok {
		failed, failure := e.failure(r, reason, phase, false)
		return failed, failure, true
	}
	if parent != nil && parent.Err() != nil {
		failed, failure := e.contextFailure(r, parent)
		return failed, failure, true
	}
	return ControlledResult{}, nil, false
}

func (e *ControlledExecutor) failure(r ControlledResult, reason ControlledReason, phase string, unknown bool) (ControlledResult, error) {
	r.Reason = reason
	r.Phase = phase
	r.OutcomeUnknown = unknown
	return r, errors.New("controlled execution stopped: " + string(reason) + " (" + phase + ")")
}
func (e *ControlledExecutor) contextFailure(r ControlledResult, ctx context.Context) (ControlledResult, error) {
	reason := ControlledCanceled
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		reason = ControlledTimeout
	}
	return e.failure(r, reason, "context", false)
}
func (e *ControlledExecutor) Stop() {
	e.stopped.Store(true)
	e.mu.Lock()
	cancel := e.cancel
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}
func (e *ControlledExecutor) Wait(ctx context.Context) error {
	if ctx == nil {
		return errors.New("controlled wait context required")
	}
	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
