package periodic

import (
	"context"
	"errors"
	"time"
)

const tidbSlowScan = 250 * time.Millisecond

func (s *TiDBScan) valid() bool {
	if s == nil {
		return true
	}
	if s.GroupDatePrefix && s.GroupIndex == "" {
		return false
	}
	if d := s.PrimaryReadTimeout; d < 0 || d > 5*time.Second || d%time.Millisecond != 0 {
		return false
	}
	if d := s.GroupReadTimeout; d < 0 || d > 5*time.Second || d%time.Millisecond != 0 || d > 0 && s.GroupIndex == "" {
		return false
	}
	if d := s.FirstPageReadTimeout; d < 0 || d > 5*time.Second || d%time.Millisecond != 0 || d > 0 && !s.GroupDatePrefix {
		return false
	}
	if s.RowsPerSec < 1 || s.RowsPerSec > 100000 || s.RequestsPerSec < 1 || s.RequestsPerSec > 1000 || s.PageRows < 1 || s.PageRows > 5000 {
		return false
	}
	return s.GroupIndex == "" || sessionIdentifier.MatchString(s.GroupIndex) && s.MaxGroups > 0 && s.MaxGroups <= 256 && s.ProbeTimeout > 0 && s.ProbeTimeout <= 5*time.Second
}

func (s *TiDBScan) primaryReadBudget() time.Duration {
	if s != nil && s.PrimaryReadTimeout > 0 {
		return s.PrimaryReadTimeout
	}
	return 3 * time.Second
}

// One limiter per pinned, serial preview or run. Keep all waits outside
// transactions and inside the preview/run deadline. A single page is the
// maximum starting burst. Even a zero-row read consumes request budget.
type tidbLimiter struct {
	config        TiDBScan
	stats         TiDBScanStats
	countProbe    *tidbCountProbe
	start, next   time.Time
	statement     time.Duration
	slowThreshold time.Duration
	lastServerErr uint16
	penalty       int
	observe       func(TiDBScanStats)
}

func newTiDBLimiter(s *TiDBScan, statement time.Duration, observe func(TiDBScanStats)) *tidbLimiter {
	if s == nil {
		return nil
	}
	return &tidbLimiter{config: *s, statement: statement, observe: observe, penalty: 1}
}

func (l *tidbLimiter) setSlowThreshold(d time.Duration) {
	if l == nil || d <= 0 {
		return
	}
	l.slowThreshold = d
}

func (l *tidbLimiter) do(ctx context.Context, explain bool, fn func(context.Context) (int, error)) error {
	if l == nil {
		_, err := fn(ctx)
		return err
	}
	return l.doWithin(ctx, explain, l.statement, fn)
}

// The parent carries the complete preview deadline. Keep high-key reads,
// group discovery and EXPLAIN on their own (normally shorter) budgets.
func (l *tidbLimiter) previewPrimary(ctx context.Context, fn func(context.Context) (int, error)) error {
	if l == nil || l.config.PrimaryReadTimeout == 0 {
		return l.do(ctx, false, fn)
	}
	return l.doWithin(ctx, false, l.config.PrimaryReadTimeout, fn)
}

func (l *tidbLimiter) doWithin(ctx context.Context, explain bool, limit time.Duration, fn func(context.Context) (int, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.start.IsZero() {
		l.start = time.Now()
	}
	if wait := time.Until(l.next); wait > 0 {
		before := time.Now()
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			l.stats.Wait += time.Since(before)
			l.report()
			return ctx.Err()
		case <-timer.C:
			l.stats.Wait += time.Since(before)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	op, cancel, signal := tidbReadOperation(ctx, limit)
	defer cancel()
	if signal != nil && signal.Err() != nil {
		return signal.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := op.Err(); err != nil {
		return err
	}
	start := time.Now()
	l.lastServerErr = 0
	n, err := fn(op)
	if stopped := op.Err(); stopped != nil {
		// Do not turn a simultaneous driver failure into a clean shutdown.
		if err == nil || signal == nil || signal.Err() == nil {
			err = stopped
		} else if !errors.Is(err, stopped) {
			err = errors.Join(err, stopped)
		}
	} else if err == nil && signal != nil {
		// A successful, drained read cannot advance the cursor or admit a batch.
		err = signal.Err()
		if err == nil {
			err = ctx.Err()
		}
	}
	l.account(start, time.Since(start), n, explain, err)
	l.report()
	return err
}

func (l *tidbLimiter) report() {
	l.stats.Elapsed = time.Since(l.start)
	if l.observe != nil {
		l.observe(l.stats)
	}
}

func (l *tidbLimiter) account(start time.Time, elapsed time.Duration, rows int, explain bool, err error) {
	l.stats.Requests++
	l.stats.Rows += int64(rows)
	if rows == 0 && !explain && err == nil {
		l.stats.EmptyPages++
	}
	l.stats.MaxLatency = max(l.stats.MaxLatency, elapsed)
	baseSlow := tidbSlowScan
	if l.slowThreshold > 0 {
		if explain {
			baseSlow = min(l.slowThreshold, max(tidbSlowScan, 500*time.Millisecond))
		} else {
			baseSlow = l.slowThreshold
		}
	}
	slow := min(l.statement/2, baseSlow)
	timeout := errors.Is(err, context.DeadlineExceeded)
	if timeout {
		l.stats.Timeouts++
	}
	switch {
	case timeout || elapsed >= slow:
		l.penalty = min(8, 2*l.penalty)
	case !explain && err == nil && elapsed < slow/2:
		l.penalty = max(1, l.penalty-1)
	}
	spacing := func(n, rate int) time.Duration {
		return (time.Duration(n)*time.Second + time.Duration(rate) - 1) / time.Duration(rate)
	}
	interval := max(spacing(1, l.config.RequestsPerSec), spacing(rows, l.config.RowsPerSec))
	l.next = start.Add(interval * time.Duration(l.penalty))
	if l.penalty > 1 {
		// A slow query can consume the whole normal interval. Still
		// leave a cooling-off gap after it before issuing another read.
		retry := start.Add(elapsed + interval*time.Duration(l.penalty-1))
		if retry.After(l.next) {
			l.next = retry
		}
	}
}
