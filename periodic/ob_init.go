package periodic

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
)

// Only NewBoundRun can construct this evidence. A phase label or an arbitrary
// wrapped error cannot establish that all the probes have joined and rolled back.
type obInitFailure struct {
	binding string
	stage   string
	writer  int
	number  uint16
	elapsed time.Duration
	cause   error
	closed  bool
}

func (e *obInitFailure) Error() string { return e.cause.Error() }
func (e *obInitFailure) Unwrap() error { return e.cause }

// InitializationRejection describes a rejected NewBoundRun (one-based writer).
// confirmed means Run has never been entered and all probe transactions ended.
// The owner must ALSO prove freshness, zero registrations and physical closure.
func (OBEngine) InitializationRejection(err error) (stage string, writer int, number uint16, elapsed time.Duration, confirmed bool) {
	e, ok := err.(*obInitFailure)
	if !ok || e == nil {
		return "", 0, 0, 0, false
	}
	return e.stage, e.writer, e.number, e.elapsed, e.closed && !errors.Is(err, sql.ErrConnDone) && !errors.Is(err, ErrRollback) && !errors.Is(err, ErrCommitUnknown) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

// NewBoundRun combines Acquire and NewRun for previously registered OBProxy
// routes. The input sessions describe the approved target and observed routes,
// never authority to write. Each connection independently checks the entire
// live catalog. No hook runs until the caller explicitly invokes Run.
func (OBEngine) NewBoundRun(ctx context.Context, conns []*sql.Conn, req OBRequest, h OBHooks) (OBRunner, []Session, error) {
	if err := validateOBStart(ctx, conns, req, h); err != nil {
		return nil, nil, err
	}
	req.Writers = slices.Clone(req.Writers)
	for i, w := range req.Writers {
		if conns[i] == nil || w.obConn != nil && w.obConn != conns[i] || w.Target != req.Plan.Spec.Target || w.LockName != "" || strings.TrimSpace(w.Worker) == "" || w.OBRoute.Proxy == 0 || w.ConnectionID == 0 || w.ConnectionID != w.OBRoute.Backend {
			return nil, nil, ErrIdentity
		}
		for j, other := range req.Writers[:i] {
			if conns[i] == conns[j] || w.Worker == other.Worker || w.ConnectionID == other.ConnectionID || w.OBRoute.Proxy == other.OBRoute.Proxy {
				return nil, nil, ErrIdentity
			}
		}
	}
	// Limit simultaneous catalog reads, join every sibling even on failure.
	// Never release a good writer or lose a failed rollback behind a peer error.
	var canonical OBPlan
	for start := 0; start < len(conns); start += 2 {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		var wg sync.WaitGroup
		var failures [2]*obInitFailure
		for i := start; i < min(start+2, len(conns)); i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p, failure := probeOBWriter(ctx, conns[i], &req.Writers[i], req.Plan, i+1, req.Remaining.Statement)
				failures[i-start] = failure
				if i == 0 {
					canonical = p
				}
			}()
		}
		wg.Wait()
		var first *obInitFailure
		for _, f := range failures {
			if f == nil {
				continue
			}
			if first == nil {
				first = f
				continue
			}
			first.closed = first.closed && f.closed
			first.cause = errors.Join(first.cause, f.cause)
		}
		if first != nil {
			return nil, nil, first
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	for i, w := range req.Writers {
		for _, other := range req.Writers[:i] {
			if w.ConnectionID == other.ConnectionID {
				return nil, nil, &obInitFailure{stage: "ob_backend_duplicate", writer: i + 1, cause: ErrIdentity, closed: true}
			}
		}
	}
	canonical.Count = req.Plan.Count
	req.Plan = canonical
	runner, err := buildOBRun(conns, req, h)
	if err != nil {
		return nil, nil, err
	}
	return runner, slices.Clone(req.Writers), nil
}

func probeOBWriter(parent context.Context, c *sql.Conn, w *Session, plan OBPlan, slot int, budget time.Duration) (p OBPlan, failure *obInitFailure) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	deadline, _ := ctx.Deadline()
	defer func() {
		if recover() != nil {
			failure = &obInitFailure{stage: "ob_init_probe", writer: slot, elapsed: time.Since(start), cause: ErrRollback}
		}
	}()
	original := *w
	for attempt := 0; ; attempt++ {
		candidate := original
		fresh, stage, closed, err := checkOBWriter(ctx, c, &candidate, plan)
		if ctx.Err() != nil {
			err = errors.Join(err, ctx.Err())
			if stage == "" {
				stage = "ob_init_probe"
			}
		}
		if err == nil {
			candidate.obConn = c
			*w = candidate
			return fresh, nil
		}
		f := &obInitFailure{stage: stage, writer: slot, cause: err, closed: closed}
		var detail *obIdentityFailure
		if errors.As(err, &detail) {
			f.stage, f.number, f.binding = detail.stage, detail.number, detail.binding
		}
		// Only an explicit server OB_TIMEOUT from a metadata SELECT is
		// retryable. The first rollback must be confirmed. Share the deadline.
		_, _, _, _, safe := (OBEngine{}).InitializationRejection(f)
		if attempt == 0 && safe && f.number == 4012 && (errors.Is(err, ErrStructure) || f.stage == "ob_table_read") && time.Until(deadline) > 100*time.Millisecond {
			select {
			case <-ctx.Done():
				f.cause = errors.Join(err, ctx.Err())
			case <-time.After(50 * time.Millisecond):
				continue
			}
		}
		f.elapsed = time.Since(start)
		return OBPlan{}, f
	}
}

func checkOBWriter(ctx context.Context, c *sql.Conn, w *Session, plan OBPlan) (p OBPlan, stage string, closed bool, err error) {
	level, err := obIdleIsolation(ctx, c)
	if err != nil {
		return OBPlan{}, "ob_tx_binding", false, err
	}
	p, stage, err = obCatalogRecheck(ctx, c, w, plan)
	if err != nil {
		return OBPlan{}, stage, true, err
	}
	if err := ctx.Err(); err != nil {
		return OBPlan{}, "ob_init_begin", true, err
	}
	txCtx, txCancel := transactionContext(ctx, sessionTimeout)
	defer txCancel()
	tx, err := c.BeginTx(txCtx, &sql.TxOptions{Isolation: level})
	if err != nil {
		return OBPlan{}, "ob_init_begin", false, obIdentityError(ctx, "ob_init_begin", err)
	}
	defer func() {
		if recover() != nil {
			p, stage, closed, err = OBPlan{}, "ob_init_probe", false, ErrRollback
			return
		}
		if rb := tx.Rollback(); rb != nil {
			if err == nil {
				stage = "ob_init_rollback"
			}
			err = errors.Join(err, ErrRollback)
			closed = false
		} else {
			closed = true
		}
	}()
	j := obJob{tx: tx, isolation: level}
	id, err := j.checkTxBinding(ctx, 0, "ob_tx_binding")
	if err != nil {
		return OBPlan{}, "ob_tx_binding", false, err
	}
	firstRoute, err := readOBTxRoute(ctx, tx, "ob_route_read")
	if err != nil {
		return OBPlan{}, "ob_route_read", false, err
	}
	if firstRoute.Proxy != w.OBRoute.Proxy {
		return OBPlan{}, "ob_registered_route", false, ErrIdentity
	}
	if firstRoute.Backend != id {
		return OBPlan{}, "ob_backend_mismatch", false, ErrIdentity
	}
	got, err := obInspectSession(ctx, tx, p.Spec.Target, w.Worker)
	if err != nil {
		var detail *obIdentityFailure
		if errors.As(err, &detail) && detail.stage != "" {
			return OBPlan{}, detail.stage, false, err
		}
		return OBPlan{}, "ob_batch_identity", false, err
	}
	if got.Target != p.Spec.Target || got.Worker != w.Worker {
		return OBPlan{}, "ob_writer_mismatch", false, ErrIdentity
	}
	if got.ConnectionID != id {
		return OBPlan{}, "ob_backend_mismatch", false, ErrIdentity
	}
	w.ConnectionID, w.OBRoute = firstRoute.Backend, firstRoute
	if _, err = j.checkTxBinding(ctx, id, "ob_tx_binding"); err != nil {
		return OBPlan{}, "ob_tx_binding", false, err
	}
	route, err := readOBTxRoute(ctx, tx, "ob_route_read")
	if err != nil {
		return OBPlan{}, "ob_route_read", false, err
	}
	if route.Proxy != w.OBRoute.Proxy {
		return OBPlan{}, "ob_proxy_changed", false, ErrIdentity
	}
	if route.Backend != id {
		return OBPlan{}, "ob_backend_mismatch", false, ErrIdentity
	}
	return p, "", false, nil
}
