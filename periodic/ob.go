package periodic

import (
	"context"
	"database/sql"
	"time"
)

// OBPrimary is the single integer-PK OceanBase path. OBTime is the
// non-partitioned OceanBase secondary time-index path (1-8 PK columns).
// OBPartition is the explicit, local-index partition path. No mode falls back
// to another.
const (
	OBPrimary Strategy = "ob.primary.v1"
	OBTime    Strategy = "ob.time.v1"
)

// OBEngine borrows preconfigured OceanBase MySQL-mode connections. The caller
// owns tenant routing, the platform lease, physical quarantine and close.
type OBEngine struct{}

// VerifiesProxyDeleteRoute advertises post-DELETE binding checks on every
// proxy write attempt, including execution and affected-row failures.
// Consumers must not infer this capability from the module version.
func (OBEngine) VerifiesProxyDeleteRoute() bool { return true }

// OBPlan.Partitions and Tablets are keyed by physical leaf: level-one
// partition names, or subpartition names when Subpartitioned is true. On
// OceanBase MySQL mode a subpartition is addressed with PARTITION (`sp`);
// SUBPARTITION (`sp`) is a syntax error on OB CE 4.3.5.2.
type OBPlan struct {
	Plan
	Partitions []string
	Tablets    map[string]int64
	IndexID    int64
	// Subpartitioned marks a two-level table. It is bound into Shape and
	// Digest only when true, so one-level plans keep their original digests.
	Subpartitioned bool `json:",omitempty"`
	GlobalIndex    bool `json:",omitempty"`
}

// OBRequest.Writers corresponds positionally to NewRun's pinned connections.
// Resume has one entry per partition with durable progress, "" for OBPrimary and OBTime.
type OBRequest struct {
	// IndependentPartitions requires OBPartition and both atomic wave hooks.
	// The callback receives only stage names and durations, on the coordinator.
	IndependentPartitions bool
	OnPhaseTiming         func(phase string, elapsed time.Duration) `json:"-"`
	Binding               Binding
	Plan                  OBPlan
	Writers               []Session
	Window                Window
	Remaining             Limits
	Resume                map[string]Cursor
	NextNumber            int
	Confirmed             int64
	// CandidateTimeout optionally bounds a candidate read independently.
	CandidateTimeout time.Duration
	// CatalogRecheckInterval optionally bounds how often full OB catalog,
	// per-backend session/safety checks, and per-partition EXPLAIN rechecks
	// repeat across waves. Zero preserves per-batch full rechecks. Max 1 minute.
	CatalogRecheckInterval time.Duration
}

// WithIndependentPartitions lets adapters opt in before either NewRun or
// NewBoundRun without replacing the identity-verifying initializer.
func (OBEngine) WithIndependentPartitions(req OBRequest, observe func(string, time.Duration)) OBRequest {
	req.IndependentPartitions, req.OnPhaseTiming = true, observe
	return req
}

type OBHooks struct {
	BeforeBatch     func(context.Context, Batch) error
	BeforeStatement func(context.Context, Batch) (StatementPermit, error)
	// BeforeStatementWave optionally replaces per-batch BeforeStatement calls.
	// Called once per wave after all writers have opened and pinned their
	// transactions in parallel. Must atomically authorize and register every
	// batch in issue order and return matching StatementPermits.
	BeforeStatementWave func(context.Context, []Batch) ([]StatementPermit, error)
	// If OBReceiptDeferred(ctx) is true, persist evidence only. Never move
	// global or per-partition checkpoints across a gap in issued numbers.
	AfterCommit func(context.Context, Receipt) error
	// AfterCommitWave optionally settles all receipts in a fully committed wave
	// in one atomic call. Not used on partial-wave failures (which fall back to
	// per-batch AfterCommit and OBReceiptDeferred).
	AfterCommitWave func(context.Context, []Receipt) error
	// RecoverDeleteTimeout additionally admits direct OB 4012 DELETE errors
	// to the lock-wait hooks, only after route and rollback confirmation.
	// The caller must accept both error numbers in those hooks.
	RecoverDeleteTimeout bool
	// ReleaseLockWait opts atomic partition waves into bounded recovery from
	// a single confirmed lock-wait rollback. Partition pacing V2 also admits
	// a bounded set of confirmed 4012 rollbacks in distinct partitions. It must durably release and audit
	// precisely this reservation, without moving a cursor, before returning nil.
	// A failure freezes the wave. A subsequent page always needs fresh permits.
	ReleaseLockWait func(context.Context, Batch, OBDeleteDiagnostic) error
	// ReleaseTerminalLockWait additionally opts into settling (never retrying)
	// exhausted or non-retryable simultaneous verified waits. Like ReleaseLockWait it must
	// durably release exactly one reservation. All active writers must have
	// committed or confirmed a direct 1205 (or opted-in 4012) rollback. Successful settlement
	// reports ErrWrite, Last = first rollback, Effect = RolledBack, Ack = Durable.
	ReleaseTerminalLockWait func(context.Context, Batch, OBDeleteDiagnostic) error
	// ReleaseAgedBatch opts atomic partition waves into a pre-DELETE budget
	// check. Persist a no-write receipt for this exact reservation. Called
	// only for a rolled-back no-write suffix after settling the prefix.
	// age includes the oldest BEGIN round trip. Never advance a cursor.
	ReleaseAgedBatch func(ctx context.Context, batch Batch, age time.Duration) error
}

// OBResult.Pending records issued batches requiring reconciliation. A frozen
// result cannot be resumed merely because old writer sessions have disappeared.
type OBResult struct {
	Result
	// StructureBatch and StructureStage identify a concrete binding or structure
	// failure ahead of a peer stop. Last and Phase still govern recovery.
	StructureBatch       int
	StructureErrorNumber uint16 // Optional server number for StructureBatch only.
	StructureStage       string
	// PeerFailureBatch and PeerFailureStage are diagnostic only. A blocked
	// writer may appear before the writer that failed in dispatch order.
	PeerFailureBatch int
	PeerFailureStage string
	Cursors          map[string]Cursor
	NextNumber       int
	Frozen           bool
	Pending          []Batch
	// Deferred records known commits after an unresolved earlier number.
	// Their cursors are evidence for reconciliation, never resume tokens.
	Deferred []Receipt
	// Dispositions contains every non-durable batch in the failed wave.
	Dispositions map[int]OBDisposition
}

type OBDisposition struct {
	BeforeGuard bool
	Effect      Effect
	Ack         Ack
	Phase       string
	Delete      OBDeleteDiagnostic
	Commit      OBCommitDiagnostic
}

// OBCommitDiagnostic describes only this batch's failed Tx.Commit call.
// Even a server error is not a rollback receipt. The outcome stays Unknown.
type OBCommitDiagnostic struct {
	Kind        string
	ErrorNumber uint16        // MySQL protocol number, only for Kind "server".
	Before      time.Duration // Successful BeginTx return to Commit entry.
	Elapsed     time.Duration // Time inside Commit.
}

// OBDeleteDiagnostic belongs only to this disposition's batch. It never
// authorizes replay or release, even if a server error number is present.
type OBDeleteDiagnostic struct {
	Kind        string        // server, deadline, canceled, execute, rows_affected, partial_batch or empty
	ErrorNumber uint16        // Only from this DELETE's ExecContext. Never a route probe or peer.
	Before      time.Duration // From successful BeginTx return to ExecContext entry.
	Elapsed     time.Duration // ExecContext alone. Excludes route probes and rollback.
}

type obDeferredKey struct{}

// OBReceiptDeferred distinguishes a peer commit beyond an unresolved batch.
// Such a receipt is for audit only. Batch.Next deliberately carries no key.
func OBReceiptDeferred(ctx context.Context) bool {
	deferred, _ := ctx.Value(obDeferredKey{}).(bool)
	return deferred
}

type OBRunner interface {
	Run(context.Context) (OBResult, error)
	Stop()
	Wait(context.Context) error
}

type OBAPI interface {
	Acquire(context.Context, *sql.Conn, Target, string) (Session, error)
	Plan(context.Context, *sql.Conn, Spec, CountRequest) (OBPlan, error)
	NewRun(context.Context, []*sql.Conn, OBRequest, OBHooks) (OBRunner, error)
	VerifyStopped(context.Context, *sql.Conn, Prior) (Proof, error)
}
