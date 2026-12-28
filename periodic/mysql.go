package periodic

import (
	"context"
	"database/sql"
	"errors"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

type Strategy string

const (
	MySQLTime      Strategy = "mysql.time.v1"
	MySQLPrimary   Strategy = "mysql.primary.v1"   // reserved
	MySQLPartition Strategy = "mysql.partition.v1" // single-level partitioned MySQL
	TiDBTuple      Strategy = "tidb.tuple.v1"      // reserved
	OBPartition    Strategy = "ob.partition.v1"    // reserved
)

type Target struct {
	Resource, ServerUUID, Schema, Table, TableID, AccountDigest string
	TimeRule                                                    string `json:",omitempty"`
}
type Session struct {
	OBRoute          OBRoute
	obConn           *sql.Conn
	Target           Target
	ConnectionID     uint64
	LockName, Worker string
}
type Filter struct {
	Field, Op, ValueType string
	Values               []string
}
type Spec struct {
	// RequireFullBatch enforces rollback on partial matches.
	// Otherwise commit actual effects, including zero, using the last candidate as the cursor.
	RequireFullBatch bool
	Target           Target
	Strategy         Strategy
	TimeColumn       string
	CutoffUTC        time.Time
	Filters          []Filter
	TiDBScan         *TiDBScan `json:",omitempty"`
	KeyIndex         string    `json:",omitempty"`
	// ForceIndex optionally names the exact (case-sensitive) secondary index
	// that orders the time keyset. Plan never trusts it: the index must exist,
	// be visible, ascending BTREE, satisfy the (prefix?, time, key suffix)
	// order and pass the EXPLAIN gate. Empty keeps automatic selection and
	// every previously approved digest unchanged. Supported only by
	// MySQLTime, MySQLPartition, OBTime and OBPartition.
	ForceIndex string `json:",omitempty"`
	// BoundedScan explicitly opts MySQLPrimary into row-counted keyset pages.
	// The planner may choose an ascending covering index instead of PRIMARY.
	BoundedScan bool `json:",omitempty"`
}
type CountRequest struct {
	Cap     int64
	Timeout time.Duration
}
type Count struct {
	State string
	Rows  int64
	At    time.Time
}
type Column struct {
	Name, SQLType, Collation string
	Precision, MaxBytes      int
}
type Plan struct {
	Spec                          Spec
	Version, Shape, Digest, Index string
	Prefix                        []string
	Time                          Column
	PK                            []Column
	Count                         Count
	ScanOrder                     []Column `json:",omitempty"`
}

// Cursor is durable only after AfterCommit succeeds. Number and Confirmed
// identify the checkpoint, not the next batch or its estimated effect.
type Cursor struct {
	Number                            int
	Confirmed                         int64
	Version, RunID, Digest, Partition string
	TimeUTC                           time.Time `json:",omitzero"`
	TimeRule                          string    `json:",omitempty"`
	UnixTime                          string    `json:",omitempty"`
	Key                               [][]byte
}
type Window struct {
	Unlimited  bool
	Start, End time.Time
}

// Limits are remaining allowances. A nil Rows or Duration explicitly means
// unlimited. Non-nil zero exhausts that budget.
type Limits struct {
	BatchSize          int
	RowsPerSec         int64
	Rows               *int64
	Duration           *time.Duration
	Statement, Receipt time.Duration
}
type Binding struct {
	TaskID, RunID, UnitID, ApprovedDigest string
	Epoch                                 uint64
}
type MySQLRequest struct {
	Lag        LagAdmission
	Binding    Binding
	Plan       Plan
	Writer     Session
	Window     Window
	Remaining  Limits
	Resume     *Cursor
	NextNumber int
	Confirmed  int64
}
type Batch struct {
	oak.ControlledBatch
	Binding         Binding
	Writer          Session
	CandidateDigest string
	Next            Cursor
}
type Receipt struct {
	oak.ControlledReceipt
	Batch Batch
}

// MySQLHooks use the same gate and two-part write permit as Hooks. Persist
// Receipt.Batch.Next with the receipt in one metadata transaction.
type MySQLHooks struct {
	LagGuard        func(context.Context, oak.ControlledBatch) error
	BeforeBatch     func(context.Context, Batch) error
	BeforeStatement func(context.Context, Batch) (StatementPermit, error)
	AfterCommit     func(context.Context, Receipt) error
	// ReleaseLockWait optionally opts serial MySQL/Primary/Partition runs into
	// bounded backoff and batch-size reduction after a confirmed rollback (or
	// pre-guard lock rollback) on a direct transient server error (1205/1213/3024).
	// When diag.Registered is true, the callback MUST durably close the
	// BeforeStatement intent without advancing any cursor before returning nil.
	// When diag.Registered is false (lock phase before BeforeStatement), no
	// write intent was registered; the callback releases any BeforeBatch hold
	// and records the diagnostic. Any error or panic stops the run with ErrReceipt.
	ReleaseLockWait func(context.Context, Batch, BatchDiagnostic) error
	// ReleaseTerminalLockWait optionally settles (without retrying) the final
	// rolled-back batch when lock-wait retries are exhausted. Successful
	// settlement reports Ack=Durable and the original error with Diagnostic set.
	ReleaseTerminalLockWait func(context.Context, Batch, BatchDiagnostic) error
}
type Effect string

const (
	NoWrite    Effect = "no_write"
	RolledBack Effect = "rolled_back"
	Committed  Effect = "committed"
	Unknown    Effect = "unknown"
)

type Ack string

const (
	NotDue      Ack = "not_due"
	Durable     Ack = "durable"
	Unconfirmed Ack = "unconfirmed"
)

type Result struct {
	Reason                       oak.ControlledReason
	Phase                        string
	Effect                       Effect
	Ack                          Ack
	Last                         *Batch
	LastReceipt                  *Receipt
	DurableCursor                *Cursor
	CommittedRows, ConfirmedRows int64
	Batches                      int
	// NextNumber is the next unused registered batch number when the serial
	// runner stopped (accounting for both committed batches and registered
	// batches settled via ReleaseLockWait / ReleaseTerminalLockWait).
	NextNumber int `json:",omitempty"`
	// Diagnostic describes the sanitized failure classification of the final
	// lock, execute, rows_affected, or commit step when the runner stops on
	// an error. Nil on normal completion or pre-transaction failures.
	Diagnostic *BatchDiagnostic `json:",omitempty"`
}
type Runner interface {
	Run(context.Context) (Result, error)
	Stop()
	Wait(context.Context) error
}
type Prior struct {
	Binding Binding
	Writers []Session
}
type Evidence struct {
	Session      Session
	State, Basis string
	ObservedAt   time.Time
}
type Proof struct {
	Prior    Prior
	Evidence []Evidence
	State    string
}
type MySQLAPI interface {
	Acquire(context.Context, *sql.Conn, Target, string) (Session, error)
	Release(context.Context, *sql.Conn, Session) error
	Plan(context.Context, *sql.Conn, Spec, CountRequest) (Plan, error)
	NewRun(context.Context, *sql.Conn, MySQLRequest, MySQLHooks) (Runner, error)
	VerifyStopped(context.Context, *sql.Conn, Prior) (Proof, error)
}

// MySQLEngine implements the MySQL time-index path. Its zero value is ready.
type MySQLEngine struct{}

type mysqlQuery interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

var (
	ErrStructure     = errors.New("periodic: target structure rejected")
	ErrPlan          = errors.New("periodic: invalid or unapproved mysql plan")
	ErrIdentity      = errors.New("periodic: target identity mismatch")
	ErrCount         = errors.New("periodic: bounded count unavailable")
	ErrLock          = errors.New("periodic: target lock unavailable")
	ErrStopProof     = errors.New("periodic: stop not confirmed")
	ErrCursor        = errors.New("periodic: invalid resume cursor")
	ErrCandidate     = errors.New("periodic: invalid candidate page")
	ErrWindow        = errors.New("periodic: outside execution window")
	ErrPartialBatch  = errors.New("periodic: candidate count changed")
	ErrWrite         = errors.New("periodic: mysql delete failed")
	ErrBudget        = errors.New("periodic: invalid execution budget")
	ErrRollback      = errors.New("periodic: rollback not confirmed; quarantine writer")
	ErrCommitUnknown = errors.New("periodic: transaction outcome unknown")
	ErrReceipt       = errors.New("periodic: commit receipt unconfirmed")
)
