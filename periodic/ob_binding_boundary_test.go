package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
	"time"
)

// Model a valid first marker followed by another result set. The first
// row is not evidence until both row and result-set cardinality are known.
type obExtraMarkerSet struct {
	driver.Rows
	extra bool
}

func (r *obExtraMarkerSet) HasNextResultSet() bool { return r.extra }
func (r *obExtraMarkerSet) NextResultSet() error {
	r.extra = false
	return nil
}

func TestOBProofPermitAndResultSets(t *testing.T) {
	for _, tc := range []string{"extra_set", "after_permit", "callback_panic"} {
		t.Run(tc, func(t *testing.T) {
			f := independentFixture(t, 2)
			one := int64(1)
			f.req.Remaining.Rows = &one
			before := f.hooks.BeforeStatementWave
			registered := 0
			f.hooks.BeforeStatementWave = func(ctx context.Context, b []Batch) ([]StatementPermit, error) {
				registered++
				permits, err := before(ctx, b)
				// The one-row budget admits only one turn. Flip the marker strictly
				// after the simulated durable registration, before dispatch to obWrite.
				f.fault = "lost_binding"
				return permits, err
			}
			rr, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := rr.(*obRun)
			if tc == "extra_set" {
				configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
					original := s.query
					s.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
						rows, e := original(q, args)
						if e == nil && q == obTxMarkerSQL {
							return &obExtraMarkerSet{Rows: rows, extra: true}, nil
						}
						return rows, e
					}
				})
			}
			calls := 0
			if !r.SetPartitionDiagnosticV2(func(point, reason string, batch, slot, _ int, guard bool, _ map[string]time.Duration, proof map[string]string) {
				calls++
				if batch != 1 || slot != 1 {
					t.Error(batch, slot)
				}
				if tc == "extra_set" {
					if guard || point != "before_begin" || reason != "row_count" || proof["value"] != "unread" || proof["name"] != "unknown" {
						t.Error(point, reason, guard, proof)
					}
					return
				}
				if !guard || point != "after_permit" || reason != "marker_value" || proof["value"] != "zero" || proof["transaction"] != "same" {
					t.Error(point, reason, guard, proof)
				}
				if tc == "callback_panic" {
					panic("private diagnostic")
				}
			}) {
				t.Fatal("callback")
			}
			out, err := r.Run(context.Background())
			if !errors.Is(err, ErrIdentity) || calls != 1 || out.Frozen || out.ConfirmedRows != 0 || out.CommittedRows != 0 || len(out.Cursors) != 0 || f.writes.Load() != 0 || f.commits.Load() != 0 || len(f.receipts) != 0 {
				t.Fatal(err, calls, out.Frozen, out.ConfirmedRows, out.CommittedRows, len(out.Cursors), f.writes.Load())
			}
			d, ok := out.Dispositions[1]
			if !ok || d.BeforeGuard != (tc == "extra_set") || (tc == "extra_set" && registered != 0) || (tc != "extra_set" && registered != 1) {
				t.Fatal(d, registered)
			}
		})
	}
}
