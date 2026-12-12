// Package periodic adds mandatory replication admission to the controlled
// MySQL executor. The caller owns the connection, target lock and durable state.
package periodic

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

type LagMode string

const (
	LagRequired       LagMode = "required"
	LagConfirmedEmpty LagMode = "confirmed_empty"
)

var (
	ErrLagMode         = errors.New("periodic: missing or unsupported lag mode")
	ErrPolicy          = errors.New("periodic: enabled policy required")
	ErrInventory       = errors.New("periodic: verified replica inventory required")
	ErrEvidence        = errors.New("periodic: missing admission evidence")
	ErrLagGuard        = errors.New("periodic: lag guard required")
	ErrEmptyDenied     = errors.New("periodic: empty inventory not authorized")
	ErrLagConflict     = errors.New("periodic: mode conflicts with inventory or guard")
	ErrBeforeBatch     = errors.New("periodic: batch preparation required")
	ErrBeforeStatement = errors.New("periodic: statement authorization required")
	ErrAfterCommit     = errors.New("periodic: commit receipt required")
)

// LagAdmission is an assertion from the trusted controller, never task input.
// Set InventoryVerified only after a successful, complete inventory lookup.
// EvidenceRef must identify its durable run/target/policy/inventory binding.
// The controller checks freshness and ownership again before each DELETE.
type LagAdmission struct {
	Mode              LagMode
	EvidenceRef       string
	PolicyEnabled     bool
	InventoryVerified bool
	ReplicaCount      int
	AllowEmpty        bool
}

type Request struct {
	Config oak.ControlledConfig
	Lag    LagAdmission
}

// StatementPermit reports both outcomes of one controller-side fence.
// Return it only after the metadata transaction is confirmed. GOC can check
// the assertions and batch identity, not the controller's durable storage.
type StatementPermit struct {
	Batch      oak.ControlledBatch
	Registered bool
	Authorized bool
}

type Hooks struct {
	// LagGuard is run-scoped (e.g. oak.BeforeBatchGuard). It may resample.
	LagGuard func(context.Context, oak.ControlledBatch) error
	// BeforeBatch prepares the batch. Do not run the lag guard again here.
	BeforeBatch func(context.Context, oak.ControlledBatch) error
	// BeforeStatement must durably register the batch and fence the write
	// in one operation. A missing or uncertain registration must fail.
	BeforeStatement func(context.Context, oak.ControlledBatch) (StatementPermit, error)
	// AfterCommit synchronously persists receipt, audit and progress.
	AfterCommit func(context.Context, oak.ControlledReceipt) error
}

func (a LagAdmission) validate(guard, prepare, fence, receipt bool) error {
	switch {
	case a.Mode != LagRequired && a.Mode != LagConfirmedEmpty:
		return ErrLagMode
	case !a.PolicyEnabled:
		return ErrPolicy
	case !a.InventoryVerified || a.ReplicaCount < 0:
		return ErrInventory
	case strings.TrimSpace(a.EvidenceRef) == "":
		return ErrEvidence
	case a.Mode == LagRequired && !guard:
		return ErrLagGuard
	case a.Mode == LagRequired && a.ReplicaCount == 0:
		return ErrLagConflict
	case a.Mode == LagConfirmedEmpty && (a.ReplicaCount != 0 || guard):
		return ErrLagConflict
	case a.Mode == LagConfirmedEmpty && !a.AllowEmpty:
		return ErrEmptyDenied
	case !prepare:
		return ErrBeforeBatch
	case !fence:
		return ErrBeforeStatement
	case !receipt:
		return ErrAfterCommit
	}
	return nil
}

// NewRun rejects incomplete admission before touching conn. The returned
// executor is one-shot. Stop and Wait are local, not server-side stop proof.
// M1 retains ControlledConfig's integer id keyset and exclusive UTC cutoff.
func NewRun(ctx context.Context, conn *sql.Conn, req Request, h Hooks) (*oak.ControlledExecutor, error) {
	if err := req.Lag.validate(h.LagGuard != nil, h.BeforeBatch != nil, h.BeforeStatement != nil, h.AfterCommit != nil); err != nil {
		return nil, err
	}
	return oak.NewControlledExecutor(ctx, conn, req.Config, oak.ControlledHooks{
		BeforeBatch: func(ctx context.Context, b oak.ControlledBatch) error {
			if req.Lag.Mode == LagRequired {
				if err := h.LagGuard(ctx, b); err != nil {
					return err
				}
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return h.BeforeBatch(ctx, b)
		},
		BeforeStatement: func(ctx context.Context, b oak.ControlledBatch) error {
			permit, err := h.BeforeStatement(ctx, b)
			if err != nil {
				return err
			}
			if permit.Batch != b || !permit.Registered || !permit.Authorized {
				return ErrBeforeStatement
			}
			return nil
		},
		AfterCommit: func(ctx context.Context, r oak.ControlledReceipt) error {
			// Run cancellation cannot revoke a commit. Only receipt persistence
			// gets a separate, bounded context; never use this context to issue SQL on conn.
			receipt, cancel := context.WithTimeout(context.WithoutCancel(ctx), req.Config.StatementTimeout)
			defer cancel()
			return h.AfterCommit(receipt, r)
		},
	})
}
