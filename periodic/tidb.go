package periodic

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// TiDBEngine uses physical row handles and a controller-owned platform lease.
// It never acquires MySQL advisory locks or dials a replacement connection.
type TiDBEngine struct {
	// CompactChecks reads physical table identity once per validation and
	// checks the memory policy in the same query as the session variables.
	// Each planning, lock, write and stop observation still starts afresh.
	CompactChecks bool
}

// TiDBPlan must be persisted intact. HighKey is an inclusive, immutable
// handle ceiling, not the last receipt. A nil ceiling means an empty table.
type TiDBPlan struct {
	DateWindow *TiDBDateWindow `json:",omitempty"`
	Plan
	HighKey         [][]byte
	GroupColumns    []TiDBGroupColumn `json:",omitempty"`
	Fallback        string            `json:",omitempty"`
	ScanStats       *TiDBScanStats    `json:",omitempty"`
	countProbe      *tidbCountProbe   // local diagnostic only, never persisted or used as evidence
	highGroup       sql.NullString    // transient probe hint, never a cursor or a plan field on the wire
	firstGroup      sql.NullString    // transient split point, never a lower bound on the new scan
	successorSplits []sql.NullString  // fresh boundaries for strict execution seeks, never serialized
	groupBounds     []sql.NullString  // fresh multi-group bounds for descending gap seeks, never serialized
	successorPage   int               // witnessed later group in this preview, never serialized
	dateOnly        bool              // keep the ordinary group seek for a single-group date hint
	continued       bool              // fresh grouped continuation only, never serialized
	firstRead       time.Duration     // initial fresh page only, never restored from a checkpoint
	probeHit        bool              // a positive subset read left the full group prefix untested
	previewDeadline time.Time         // original deadline of a verified group probe, never serialized
	noPad           bool              // derived on every metadata check, bound into Shape
}

// TiDBScan opts a single integer ISO handle into paced, bounded reads.
// Set GroupIndex to "auto" or a specific index for grouped admission.
// Empty GroupIndex explicitly selects the physical primary key path.
type TiDBScan struct {
	GroupIndex                           string
	MaxGroups                            int
	ProbeTimeout                         time.Duration
	AllowPrimary                         bool
	RowsPerSec, RequestsPerSec, PageRows int
	// PrimaryReadTimeout applies only to nonlocking ISO samples and
	// primary data pages, including the preview prefix. Zero retains the
	// original plan encoding and 3s query hint. Maximum 5s.
	PrimaryReadTimeout time.Duration `json:",omitempty"`
	// GroupDatePrefix opts into an inclusive group/date index cursor.
	// Equal dates are scanned again after the preceding durable receipt.
	GroupDatePrefix bool `json:",omitempty"`
	// SampleFromHigh reads the eight highest handles instead of the eight
	// lowest when checking ISO values. Candidate validation is unchanged.
	SampleFromHigh bool `json:",omitempty"`
	// GroupReadTimeout applies to nonlocking group discovery only, inside
	// the existing probe or run budget. Zero keeps the 3s query hint.
	GroupReadTimeout time.Duration `json:",omitempty"`
	// FirstPageReadTimeout only bounds the initial nonlocking date page
	// within each group. Zero keeps the three-second SQL hint and the
	// regular statement budget. No effect on locking reads or writes.
	FirstPageReadTimeout time.Duration `json:",omitempty"`
}

type TiDBGroupColumn struct {
	Column
	Nullable bool
}

// TiDBScanStats describes logical, nonlocking reads, including EXPLAIN
// requests. Rows counts returned rows, not storage engine keys examined.
type TiDBScanStats struct {
	Rows, Requests, Groups, EmptyPages, Timeouts int64
	Elapsed, Wait, MaxLatency                    time.Duration
}

type TiDBRequest struct {
	// CombineDateChecks combines the physical, safety and ordering reads
	// within each continued date page's guard. Requires CompactChecks.
	CombineDateChecks bool `json:",omitempty"`
	// CombinePlanCheck runs each per-batch plan recheck (session identity,
	// physical table, privileges, foreign keys, triggers, collation ordering,
	// columns, and secondary indexes) in a single UNION ALL query inside the
	// active transaction when TiDBEngine.CompactChecks is enabled. Zero
	// preserves the legacy multi-query recheck.
	CombinePlanCheck bool `json:",omitempty"`
	// UseDateReadAhead permits bounded read-only batches at a dense
	// inclusive date boundary on a fresh continued scan. Never extends
	// a transaction, cursor, row limit or deadline. Defaults to false.
	UseDateReadAhead bool `json:",omitempty"`
	// PlanRecheckInterval moves steady-state metadata/identity rechecks
	// (checkPlan) outside the per-batch row-lock transaction and runs them
	// periodically on the same pinned connection: at run start (NewRun),
	// before the first batch, whenever PlanRecheckInterval elapses or
	// PlanRecheckBatches batches commit, on scan-only checkpoints, and
	// immediately after DDL/schema errors (such as TiDB 8028) or retries.
	// Zero preserves the legacy per-batch in-transaction checkPlan.
	// Maximum 30s.
	PlanRecheckInterval time.Duration `json:",omitempty"`
	// PlanRecheckBatches bounds the maximum number of committed batches
	// between periodic checkPlan rechecks when PlanRecheckInterval > 0.
	// Zero defaults to 20 when PlanRecheckInterval > 0. Maximum 100.
	// Must be 0 when PlanRecheckInterval == 0.
	PlanRecheckBatches int `json:",omitempty"`
	// DateReadAheadBatches expands steady-state ordered grouped / date-index
	// candidate read-ahead up to this many complete batches (2..8, capped by
	// scan.PageRows, scan.RowsPerSec, 2*Remaining.RowsPerSec, remaining rows,
	// and 5000) with a bounded TTL (DateReadAheadTTL, default 6s). Requires
	// UseDateReadAhead. Zero preserves legacy UseDateReadAhead behavior.
	// Maximum 8.
	DateReadAheadBatches int `json:",omitempty"`
	// DateReadAheadTTL bounds the lifetime of a read-ahead buffer when
	// DateReadAheadBatches > 0. Zero defaults to 6s when
	// DateReadAheadBatches > 0. Range: 2s..10s. Must be 0 when
	// DateReadAheadBatches == 0.
	DateReadAheadTTL time.Duration `json:",omitempty"`
	// ExplainReusePages allows skipping redundant EXPLAIN calls on
	// consecutive steady-state continuation pages within the same group
	// using the exact same query template, limit and range mode, re-verifying
	// EXPLAIN on the first page and first continuation page of each group, on
	// any shape/boundary/limit/group change, on any error/retry/release/penalty,
	// and every ExplainReusePages pages (or 10s). Zero keeps legacy per-page
	// EXPLAIN. Range: 0 or 2..32.
	ExplainReusePages int `json:",omitempty"`
	// SlowScanThreshold overrides the default 250ms scan-limiter slow
	// threshold during execution so healthy multi-batch prefetch scans over
	// tombstone-heavy tables are not falsely penalized, while still backing
	// off on genuine slow scans and timeouts. Zero keeps the legacy 250ms
	// threshold. Maximum 2500ms (further capped by Statement/2).
	SlowScanThreshold time.Duration `json:",omitempty"`
	// UseFreshGroupReadTimeout opts the initial nonlocking date page into
	// the in-memory preview's read budget. Requires a 5s statement limit.
	// A resume, a serialized plan or a shorter limit never inherits it.
	UseFreshGroupReadTimeout bool
	// UseProbedGroupReadTimeout permits a single 12s nonlocking read when
	// a fresh 8s preview proved a lower bound without reading the full
	// first group (a date probe or an eligible successor seek).
	// Requires UseFreshGroupReadTimeout. Never changes the scan bounds.
	UseProbedGroupReadTimeout bool
	// ShareGroupPreviewBudget lets the same first ordered group read
	// borrow two unused seconds from a verified ten-second preview.
	// Requires UseProbedGroupReadTimeout and UseContinuedGroupReadTimeout.
	// The caller must reserve lease headroom for a fourteen-second read.
	ShareGroupPreviewBudget bool
	// UseExtendedGroupReadTimeout lets the same ordered page borrow six
	// seconds instead of two. Requires ShareGroupPreviewBudget, a fresh
	// preview and lease headroom for eighteen seconds. Defaults to false.
	UseExtendedGroupReadTimeout bool `json:",omitempty"`
	// UseProbedDateIndexReadTimeout separately permits a single 12s
	// nonlocking read from the start of a date-leading index after a
	// qualified subset hit. Requires UseContinuedDateIndexReadTimeout.
	UseProbedDateIndexReadTimeout bool
	// UseExtendedDateIndexReadTimeout shares unused time from a verified
	// UseRemainingDateIndexBudget preview with that one full read. Requires
	// UseProbedDateIndexReadTimeout and lease headroom for eighteen seconds.
	UseExtendedDateIndexReadTimeout bool `json:",omitempty"`
	// UseContinuedGroupReadTimeout lets nonlocking group/date continuation
	// pages use the existing five-second statement limit on a fresh run.
	// Requires UseFreshGroupReadTimeout. It never retries an interruption.
	UseContinuedGroupReadTimeout bool
	// UseSuccessorReadBudget shares up to three extra seconds across
	// strict group seeks after durable zero-row pages on a fresh run.
	// Requires UseContinuedGroupReadTimeout. No retries or range changes.
	UseSuccessorReadBudget bool
	// UseSuccessorSplits bounds a strict seek by a freshly discovered
	// group. Always visit intervening values first, then read the full
	// group page. Requires UseSuccessorReadBudget and a later-group hit.
	UseSuccessorSplits bool
	// ShareSuccessorPageBudget lets one freshly witnessed group's first
	// ordered page spend the unused portion of UseSuccessorReadBudget.
	// Requires UseSuccessorSplits and consecutive acknowledged empty groups.
	ShareSuccessorPageBudget bool
	// UseReverseGroupSeek uses descending open-gap seeks against freshly
	// discovered multi-group bounds during a fresh execution to avoid
	// scanning deleted prefixes at the low end of each group. Every
	// intervening or newly inserted group is still visited in ascending
	// order. Defaults to false and never applies on resume.
	UseReverseGroupSeek bool `json:",omitempty"`
	// UseContinuedDateIndexReadTimeout separately opts a date-leading
	// index into the same nonlocking continuation budget. The group
	// option alone never changes a date-leading read.
	UseContinuedDateIndexReadTimeout bool
	// ISOScanRows opts single integer clustered keys into bounded date prefiltering.
	// Zero preserves locked-page scanning. Empty pages require the same durable
	// zero-row acknowledgement but have NoWrite effect and no target transaction.
	// An approved Spec.TiDBScan supersedes this legacy page setting.
	ISOScanRows int
	Binding     Binding
	Plan        TiDBPlan
	Writer      Session
	Window      Window
	Remaining   Limits
	Resume      *Cursor
	NextNumber  int
	Confirmed   int64
}

type TiDBHooks struct {
	// Optional synchronous observation outside transactions. No row values
	// or checkpoint keys are included.
	OnScan          func(TiDBScanStats)
	BeforeBatch     func(context.Context, Batch) error
	BeforeStatement func(context.Context, Batch) (StatementPermit, error)
	// BeforeCommit must recheck the original registration and current lease,
	// without registering a second intent. A refusal causes rollback.
	BeforeCommit func(context.Context, Batch) error
	AfterCommit  func(context.Context, Receipt) error
	// ReleaseLockWait optionally opts TiDB serial runs into bounded backoff
	// and batch-size reduction after a confirmed rollback (or pre-guard lock
	// rollback) on a direct transient server error (1205/1213/3024/9007/8022/8028).
	// When diag.Registered is true, the callback MUST durably close the
	// BeforeStatement intent without advancing any cursor before returning nil.
	// Any error or panic stops the run with ErrReceipt.
	ReleaseLockWait func(context.Context, Batch, BatchDiagnostic) error
	// ReleaseTerminalLockWait optionally settles (without retrying) the final
	// rolled-back batch when lock-wait retries are exhausted.
	ReleaseTerminalLockWait func(context.Context, Batch, BatchDiagnostic) error
	// ReleaseGuardTimeout opts into one fresh selection after a local
	// deadline at the post-DELETE fence and an acknowledged ROLLBACK.
	// BeforeCommit must be a read-only fence. Persist the release of the
	// exact registered intent, without advancing the cursor, before
	// returning nil. Any error or panic stops recovery with ErrReceipt.
	ReleaseGuardTimeout func(context.Context, Batch, BatchDiagnostic) error
}

type TiDBAPI interface {
	Acquire(context.Context, *sql.Conn, Target, string) (Session, error)
	Release(context.Context, *sql.Conn, Session) error
	Plan(context.Context, *sql.Conn, Spec, CountRequest) (TiDBPlan, error)
	NewRun(context.Context, *sql.Conn, TiDBRequest, TiDBHooks) (Runner, error)
	VerifyStopped(context.Context, *sql.Conn, Prior) (Proof, error)
}

const TiDBClusterIdentity = "tidb-cluster"

var (
	ErrTiDBISODate      = errors.New("periodic: invalid TiDB ISO date")
	ErrTiDBBeforeCommit = errors.New("periodic: TiDB commit fence required")
	ErrTiDBWrite        = errors.New("periodic: TiDB delete failed")
)
