package periodic

import (
	"context"
	"database/sql"
	"time"
)

// NewPacedRun limits visible keys, including predicate misses, independently
// of write throughput. One page may be read immediately. Limit optional
// whole-pass verification to half the remaining rows, leaving at least as
// much room to visit the same keys before another tick can acquire a budget.
func (e PrimaryEngine) NewPacedRun(ctx context.Context, conn *sql.Conn, req PrimaryRequest, h PrimaryHooks, rowsPerSec int64) (Runner, error) {
	if rowsPerSec <= 0 || req.Scan.Span > PrimaryMaxSpan {
		return nil, ErrBudget
	}
	req.Scan.Span = min(req.Scan.Span, rowsPerSec)
	r, err := e.newPrimaryRun(ctx, conn, req, h)
	if err != nil {
		return nil, err
	}
	r.pace = &primaryReadPacer{rate: rowsPerSec, whole: req.EnforceTotalBudget, span: req.Scan.Span, checkLimit: (req.Scan.Rows - r.cursor.Scanned) / 2}
	return r, nil
}

type primaryReadPacer struct {
	whole                           bool
	rate, span, checked, checkLimit int64
	next                            time.Time
}

func (p *primaryReadPacer) charge(started time.Time, n int64) {
	p.next = started.Add(time.Duration((n*int64(time.Second)-1)/p.rate + 1))
}

func (p *primaryReadPacer) wait(ctx context.Context) error {
	if d := time.Until(p.next); d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
	return ctx.Err()
}
