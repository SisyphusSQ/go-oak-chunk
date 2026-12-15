package periodic

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// TiDBEngine uses physical row handles and a controller-owned platform lease.
// It never acquires MySQL advisory locks or dials a replacement connection.
type TiDBEngine struct{}

// TiDBPlan must be persisted intact. HighKey is an inclusive, immutable
// handle ceiling, not the last receipt. A nil ceiling means an empty table.
type TiDBPlan struct {
	Plan
	HighKey      [][]byte
	GroupColumns []TiDBGroupColumn `json:",omitempty"`
	Fallback     string            `json:",omitempty"`
	ScanStats    *TiDBScanStats    `json:",omitempty"`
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
