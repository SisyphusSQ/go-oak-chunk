package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkOBDeleteBuild500(b *testing.B) {
	stamp := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p := OBPlan{Plan: Plan{Spec: Spec{Strategy: OBPartition, Target: Target{Schema: "app", Table: "events"}, CutoffUTC: stamp.Add(time.Hour)}, Time: Column{Name: "ts", SQLType: "datetime"}, PK: []Column{{Name: "id", SQLType: "bigint unsigned"}}}}
	page := make([]Cursor, 500)
	for i := range page {
		page[i] = Cursor{Partition: "p0", TimeUTC: stamp, Key: [][]byte{[]byte(strconv.Itoa(i + 1000000))}}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, args, err := obDelete(p, "p0", page, Window{Unlimited: true}); err != nil || len(args) != 501 {
			b.Fatal(err)
		}
	}
}

func TestOBTailAttribution(t *testing.T) {
	f := independentFixture(t, 4)
	rows := int64(8)
	f.req.Remaining.Rows = &rows
	var table, del atomic.Int32
	configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
		s.observeSQL = func(ctx context.Context, q string) {
			kind := f.engine.PartitionStatementV1(ctx)
			switch kind {
			case "table":
				if q != obTableIDSQL {
					t.Error("tag escaped table query")
				}
				table.Add(1)
			case "delete":
				if !strings.HasPrefix(q, "DELETE ") {
					t.Error("tag escaped delete")
				}
				del.Add(1)
			case "":
				if strings.HasPrefix(q, "DELETE ") {
					t.Error("missing DELETE tag")
				}
			default:
				t.Error("invalid statement tag")
			}
		}
	})
	counts := map[string]int{}
	f.req.OnPhaseTiming = func(k string, d time.Duration) { counts[k]++ }
	r := admissionRunner(t, f, nil)
	if !r.SetPartitionGroupingV1() || !r.SetPartitionBurstGroupingV1() {
		t.Fatal("grouping")
	}
	out, err := r.Run(context.Background())
	if err != nil || out.ConfirmedRows != rows || int(table.Load()) != counts["prepare_table"] || int(del.Load()) != counts["delete"] || counts["prepare_table_miss"] == 0 || counts["delete_cached"] == 0 ||
		counts["prepare_table_miss"]+counts["prepare_table_expired"] != counts["prepare_table"] ||
		counts["delete_checked"]+counts["delete_cached"] != counts["delete"] {
		t.Fatal(err, out.ConfirmedRows, counts)
	}
}

func TestOBTailScopeAndFailures(t *testing.T) {
	for _, mode := range []string{"expired", "disabled", "no_observer", "identity_failure", "delete_failure"} {
		t.Run(mode, func(t *testing.T) {
			f := independentFixture(t, 2)
			if f.engine.PartitionStatementV1(nil) != "" {
				t.Fatal("nil context classified")
			}
			n := int64(2)
			f.req.Remaining.Rows = &n
			seen := map[string]int{}
			if mode != "no_observer" {
				f.req.OnPhaseTiming = func(k string, _ time.Duration) { seen[k]++ }
			} else {
				configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
					s.observeSQL = func(ctx context.Context, _ string) {
						if f.engine.PartitionStatementV1(ctx) != "" {
							t.Error("unexpected tag")
						}
					}
				})
			}
			switch mode {
			case "disabled":
				f.req.CatalogRecheckInterval = 0
			case "identity_failure":
				f.fault = "table_intx"
			case "delete_failure":
				f.deleteResult = func(int64) (driver.Result, error) { return nil, errors.New("failed") }
			}
			r := admissionRunner(t, f, nil)
			if mode == "expired" {
				for _, w := range f.req.Writers {
					r.verifiedBackends[w.ConnectionID] = time.Now().Add(-2 * time.Minute)
				}
			}
			out, err := r.Run(context.Background())
			switch mode {
			case "identity_failure":
				if err == nil || seen["prepare_table_miss"] == 0 || seen["delete"] != 0 {
					t.Fatal(err, seen)
				}
			case "delete_failure":
				if err == nil || seen["delete_checked"] == 0 || seen["delete_checked"] != seen["delete"] {
					t.Fatal(err, seen)
				}
			default:
				if err != nil || out.ConfirmedRows != 2 || mode != "no_observer" && seen["prepare_table_"+mode] != 2 {
					t.Fatal(err, seen)
				}
			}
		})
	}
}
