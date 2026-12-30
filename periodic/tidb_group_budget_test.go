package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestTiDBRemainingGroupBudget(t *testing.T) {
	for _, tc := range []string{"full", "disabled", "short", "canceled", "read error", "bad range"} {
		t.Run(tc, func(t *testing.T) {
			p, first, _ := progressFixture(t)
			p.highGroup = first.fields[0]
			p.Count = Count{State: "unavailable"}
			p.firstRead = 8 * time.Second
			p.Spec.TiDBScan.RequestsPerSec = 1000
			v := TiDBPreview{ProbeHighGroup: true, ProbeGroupDate: true, ExtendFirstGroupSeek: true,
				FirstGroupReadTimeout: p.firstRead, GroupDiscoveryTimeout: 10 * time.Second, UseRemainingGroupBudget: tc != "disabled"}
			budget := 10 * time.Second
			if tc == "short" {
				budget = time.Second
			}
			ctx, cancel := context.WithTimeout(context.Background(), budget)
			defer cancel()
			end, _ := ctx.Deadline()
			var reads, plans int
			var hint int
			c := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, q string) {
					d, ok := op.Deadline()
					if !ok || d.After(end) {
						t.Fatal("unbounded read")
					}
					explain := strings.HasPrefix(q, "EXPLAIN ")
					var ms int
					if _, err := fmt.Sscanf(strings.TrimPrefix(q, "EXPLAIN "), "SELECT /*+ MAX_EXECUTION_TIME(%d) */", &ms); err != nil {
						t.Fatal(err)
					}
					if explain && time.Until(d) > 3*time.Second {
						t.Fatal("long explain")
					}
					if !strings.Contains(q, "`id` <= ?") {
						if ms != 8000 || time.Until(d) > p.firstRead {
							t.Fatal("extended discovery")
						}
						return
					}
					if tc == "disabled" || tc == "short" {
						if ms != 8000 || time.Until(d) > p.firstRead {
							t.Fatal("unexpected extension")
						}
					} else if ms <= 8000 || ms > 10000 || !explain && time.Until(d) <= 8*time.Second {
						t.Fatal("missing or excessive first-page allowance", ms)
					}
					if explain {
						hint = ms
						plans++
					} else if ms != hint {
						t.Fatal("changed statement after explain")
					}
				},
				query: func(q string, _ []driver.NamedValue) (driver.Rows, error) {
					page := strings.Contains(q, "`id` <= ?")
					if strings.HasPrefix(q, "EXPLAIN ") {
						bound := `["","middle"), ("middle",+inf]`
						if page {
							bound = `["middle" -inf,"middle" "2026-01-02")`
							if tc == "bad range" {
								bound = "wrong"
							}
						}
						access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
						return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"},
							[]driver.Value{"IndexRangeScan_2", access, "range:" + bound + ", keep order:true"}), nil
					}
					if !page {
						return mysqlRows("g,ts"), nil
					}
					reads++
					if tc == "read error" {
						return nil, errors.New("read failed")
					}
					if tc == "canceled" {
						cancel()
					}
					return mysqlRows("ts,id"), nil
				},
			})
			l := newTiDBLimiter(p.Spec.TiDBScan, 3*time.Second, nil)
			err := p.countGroups(ctx, c, l, 1, v)
			if plans != 1 || p.firstRead != 8*time.Second || p.probeHit || p.Count.Rows != 0 {
				t.Fatal("changed execution evidence")
			}
			if tc == "bad range" {
				if !errors.Is(err, errTiDBIndexPlan) || reads != 0 || l.stats.Requests != 3 {
					t.Fatal("accepted unsafe plan", err)
				}
				return
			}
			if reads != 1 || l.stats.Requests != 4 {
				t.Fatal("unexpected retry or skipped page", reads, l.stats.Requests)
			}
			if tc == "read error" || tc == "canceled" {
				if err == nil || p.Count.State != "unavailable" {
					t.Fatal("accepted incomplete read")
				}
			} else if err != nil || p.Count.State != "exact" {
				t.Fatal("expected exact empty count", err)
			}
		})
	}
}

// A verified date-leading preview may spend the remaining count
// budget once. The SQL still starts at the beginning of the index.
func TestTiDBRemainingDateIndexBudget(t *testing.T) {
	for _, tc := range []string{"full", "disabled", "no evidence", "short", "cap", "error", "cancelled", "bad plan"} {
		t.Run(tc, func(t *testing.T) {
			p := dateFixture(t)
			p.Index, p.Prefix = "by_time", []string{"ts", "n"}
			p.GroupColumns = []TiDBGroupColumn{{Column: p.Time, Nullable: true}}
			p.HighKey = [][]byte{[]byte("17")}
			p.Count = Count{State: "unavailable"}
			p.firstRead = 8 * time.Second
			p.Spec.TiDBScan.RequestsPerSec = 1000
			v := TiDBPreview{ProbeDateIndex: true, UseRemainingGroupBudget: tc != "no evidence", UseRemainingDateIndexBudget: tc != "disabled"}
			budget := 10 * time.Second
			if tc == "short" {
				budget = time.Second
			}
			capRows := int64(1)
			if tc == "cap" {
				capRows = 2
			}
			ctx, cancel := context.WithTimeout(context.Background(), budget)
			defer cancel()
			end, _ := ctx.Deadline()
			var plans, reads int
			var stmt string
			c := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, q string) {
					d, ok := op.Deadline()
					explain := strings.HasPrefix(q, "EXPLAIN ")
					var ms int
					if _, err := fmt.Sscanf(strings.TrimPrefix(q, "EXPLAIN "), "SELECT /*+ MAX_EXECUTION_TIME(%d) */", &ms); err != nil {
						t.Error(err)
					}
					if !ok || d.After(end) || explain && time.Until(d) > 3*time.Second {
						t.Error("deadline escaped", q)
					}
					if tc == "disabled" || tc == "no evidence" || tc == "short" || tc == "cap" {
						if ms != 8000 || time.Until(d) > 8*time.Second {
							t.Error("extended ordinary date read", ms)
						}
					} else if ms <= 8000 || ms > 10000 || !explain && time.Until(d) <= 8*time.Second {
						t.Error("date preview did not use count remainder", ms)
					}
				},
				query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
					if !strings.Contains(q, "WHERE `ts` < ? AND `id` <= ? ORDER BY `ts` LIMIT ?") || len(a) != 3 || a[0].Value != "2026-01-02" || a[1].Value != int64(17) {
						t.Error("changed range", q)
					}
					if strings.HasPrefix(q, "EXPLAIN ") {
						plans++
						stmt = strings.TrimPrefix(q, "EXPLAIN ")
						desc := `range:[-inf,"2026-01-02"), keep order:true`
						if tc == "bad plan" {
							desc = "range:[-inf,+inf], keep order:true"
						}
						return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", "table:" + p.Spec.Target.Table + ", index:by_time(ts, n)", desc}), nil
					}
					reads++
					if q != stmt {
						t.Error("unexplained query")
					}
					switch tc {
					case "error":
						return nil, errors.New("read failed")
					case "cancelled":
						cancel()
					}
					return mysqlRows("ts,id"), nil
				},
			})
			l := newTiDBLimiter(p.Spec.TiDBScan, 3*time.Second, nil)
			err := p.countGroups(ctx, c, l, capRows, v)
			if plans != 1 || p.firstRead != 8*time.Second || p.probeHit || p.Count.Rows != 0 {
				t.Error("leaked read budget")
			}
			if tc == "bad plan" {
				if !errors.Is(err, errTiDBIndexPlan) || reads != 0 {
					t.Error("bad range accepted", err)
				}
				return
			}
			if reads != 1 || l.stats.Requests != 2 {
				t.Error("unexpected retry or skipped page", reads)
			}
			if tc == "error" || tc == "cancelled" {
				if err == nil || p.Count.State != "unavailable" {
					t.Error("failure counted as empty")
				}
			} else if err != nil || p.Count.State != "exact" {
				t.Error("not exact", err)
			}
		})
	}
}

func TestTiDBDateBudgetRequiresVerifiedPreviewOptions(t *testing.T) {
	for _, v := range []TiDBPreview{
		{UseRemainingDateIndexBudget: true, ProbeDateIndex: true},
		{UseRemainingDateIndexBudget: true, UseRemainingGroupBudget: true, ExtendFirstGroupSeek: true,
			FirstGroupReadTimeout: 8 * time.Second, GroupDiscoveryTimeout: 10 * time.Second},
	} {
		if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, Spec{}, CountRequest{Cap: 1, Timeout: 10 * time.Second}, v); !errors.Is(err, ErrBudget) {
			t.Fatal("incomplete date budget accepted", err)
		}
	}
}

func TestTiDBRemainingGroupBudgetRequiresBoundedPreview(t *testing.T) {
	for _, mode := range []string{"cap", "short", "long", "discovery", "first", "seek"} {
		v := TiDBPreview{ExtendFirstGroupSeek: true, FirstGroupReadTimeout: 8 * time.Second,
			GroupDiscoveryTimeout: 10 * time.Second, UseRemainingGroupBudget: true, ProbeGroupDate: true,
			ProbeHighGroup: true, HighReadTimeout: 8 * time.Second}
		s := groupSpec()
		cfg := s.TiDBScan
		cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
		cfg.FirstPageReadTimeout, cfg.GroupReadTimeout = 5*time.Second, 5*time.Second
		count := CountRequest{Cap: 1, Timeout: 10 * time.Second}
		switch mode {
		case "cap":
			count.Cap++
		case "short":
			count.Timeout -= time.Millisecond
		case "long":
			count.Timeout += time.Millisecond
		case "discovery":
			v.GroupDiscoveryTimeout -= time.Millisecond
		case "first":
			v.FirstGroupReadTimeout -= time.Millisecond
		case "seek":
			v.ExtendFirstGroupSeek = false
		}
		if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, s, count, v); !errors.Is(err, ErrBudget) {
			t.Fatal("bad budget accepted", mode, err)
		}
	}
}
