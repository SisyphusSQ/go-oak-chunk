package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

// The first page misses. Future ids can contain a hole, an eligible suffix,
// or just misses. No assumptions about the ordering of id and timestamp.
func TestPacedPrimaryEmptySpans(t *testing.T) {
	for _, name := range []string{"empty", "mixed", "budget", "sparse", "bad_probe", "bad_first", "cancel"} {
		t.Run(name, func(t *testing.T) {
			f := newPrimaryFixture(t)
			f.request.Scan = PrimaryLimits{Span: 12, Rows: 100, Duration: time.Minute}
			f.request.Remaining.BatchSize = 2
			if name == "budget" {
				f.request.Scan.Rows = 5
			}
			var pages, probes, advances int
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if err := f.conn.Raw(func(c any) error {
				c.(*mysqlScript).query = func(q string, a []driver.NamedValue) (driver.Rows, error) {
					switch {
					case strings.HasSuffix(q, " ORDER BY `id` DESC LIMIT 1"):
						return mysqlRows("id", []driver.Value{int64(14)}), nil
					case strings.HasSuffix(q, " ORDER BY `id` LIMIT 1"):
						low := int64(1)
						if len(a) == 2 {
							low = a[1].Value.(int64) + 1
						}
						if low > 14 {
							return mysqlRows("id"), nil
						}
						return mysqlRows("id", []driver.Value{low}), nil
					case strings.HasPrefix(q, "SELECT COUNT(*), MIN(CASE WHEN"):
						probes++
						if !f.inTx || !strings.Contains(q, "FORCE INDEX (`PRIMARY`)"+primaryBetween) || !strings.Contains(q, "`ts` < ? AND `tenant` = ?") || len(a) != 4 || a[0].Value != "2026-01-01 00:00:00" || a[1].Value != int64(7) || a[2].Value != int64(3) || a[3].Value != int64(14) {
							t.Fatalf("invalid probe: %s %+v", q, a)
						}
						n := int64(12)
						var first driver.Value
						switch name {
						case "sparse":
							n = 3
						case "mixed":
							first = int64(7)
						case "bad_first":
							first = int64(15)
						case "bad_probe":
							n = 13
						case "cancel":
							cancel()
							return nil, context.Canceled
						}
						return mysqlRows("n,first", []driver.Value{n, first}), nil
					case strings.HasPrefix(q, "SELECT `id`, CASE WHEN"):
						pages++
						var data [][]driver.Value
						for k := a[2].Value.(int64); k <= a[3].Value.(int64) && int64(len(data)) < a[4].Value.(int64); k++ {
							var ts driver.Value
							if name == "mixed" && (k == 7 || k == 8 || k == 14) {
								ts = "2025-01-01 00:00:00.000001"
							}
							data = append(data, []driver.Value{k, ts})
						}
						return mysqlRows("id,ts", data...), nil
					}
					return f.primaryQuery(q, a)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			f.callbacks.Save = func(_ context.Context, e PrimaryEvent) error {
				if f.inTx || e.VisibleRows > e.SpanRows {
					t.Fatalf("invalid event: %+v", e)
				}
				if e.Phase == PrimaryAdvance {
					advances++
				}
				f.saved = e.Cursor
				return nil
			}
			runner, err := (PrimaryEngine{}).NewPacedRun(ctx, f.conn, f.request, f.callbacks, 50000)
			if err != nil {
				t.Fatal(err)
			}
			out, err := runner.Run(ctx)
			switch name {
			case "bad_probe", "bad_first", "cancel":
				if err == nil || f.deletes != 0 || f.saved.After != "2" || f.saved.Scanned != 2 || f.saved.Complete {
					t.Fatalf("unsafe advance: %+v %v", f.saved, err)
				}
			case "budget":
				if err != nil || probes != 0 || f.saved.After != "5" || f.saved.Scanned != 5 || out.Phase != PrimaryYield {
					t.Fatalf("overran: %+v %v", f.saved, err)
				}
			case "mixed":
				if err != nil || probes != 1 || !slices.Equal(f.ids, []int64{7, 8, 14}) || f.saved.Scanned != 22 || !f.saved.Complete || f.saved.Confirmed != 3 || f.deletes != 2 {
					t.Fatalf("mixed: %+v %v %v probes=%d", f.saved, err, f.ids, probes)
				}
			default:
				want := int64(14)
				if name == "sparse" {
					want = 5
				}
				if err != nil || probes != 1 || advances != 2 || pages != 1 || f.saved.After != "14" || f.saved.Scanned != want || !f.saved.Complete || f.deletes != 0 || out.Reason != oak.ControlledExhausted {
					t.Fatalf("empty pages=%d advances=%d probes=%d saved=%+v err=%v", pages, advances, probes, f.saved, err)
				}
			}
		})
	}
}

func TestPrimaryReadRollbackEvidence(t *testing.T) {
	f := newPrimaryFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := f.conn.Raw(func(c any) error {
		s := c.(*mysqlScript)
		s.rollback = func() error { return errors.New("driver stopped") }
		s.query = func(q string, a []driver.NamedValue) (driver.Rows, error) {
			if strings.HasPrefix(q, "SELECT `id`, CASE WHEN") {
				cancel()
				return nil, ctx.Err()
			}
			return f.primaryQuery(q, a)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	res, err := f.runner().Run(ctx)
	if !errors.Is(err, ErrRollback) || !errors.Is(err, context.Canceled) || !IsPrimaryReadRollback(err) || res.Phase != "select" || res.Effect != NoWrite || res.Ack != NotDue || res.Last != nil || f.deletes != 0 {
		t.Fatalf("read rollback: %+v %v", res, err)
	}
	if IsPrimaryReadRollback(errors.Join(err, ErrRollback)) || IsPrimaryReadRollback(errors.Join(err, ErrCommitUnknown)) || IsPrimaryReadRollback(ErrRollback) {
		t.Fatal("ambiguous failure treated as read-only")
	}
}

func TestPrimaryReadDriverDeadlineIsSanitized(t *testing.T) {
	f := newPrimaryFixture(t)
	if err := f.conn.Raw(func(c any) error {
		s := c.(*mysqlScript)
		s.rollback = func() error { return errors.New("private rollback") }
		s.query = func(q string, a []driver.NamedValue) (driver.Rows, error) {
			if strings.HasPrefix(q, "SELECT `id`, CASE WHEN") {
				return nil, errors.Join(errors.New("private driver"), context.DeadlineExceeded)
			}
			return f.primaryQuery(q, a)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	out, err := f.runner().Run(context.Background())
	if !IsPrimaryReadRollback(err) || !errors.Is(err, ErrCandidate) || !errors.Is(err, context.DeadlineExceeded) ||
		strings.Contains(err.Error(), "private") || out.Reason != oak.ControlledTimeout || out.Effect != NoWrite || out.Ack != NotDue || f.deletes != 0 {
		t.Fatalf("lost read timeout: %+v %v", out, err)
	}
}
