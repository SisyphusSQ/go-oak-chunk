package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestTiDBGroupSetVersion(t *testing.T) {
	for _, v := range []string{"7.1.5", "8.5.2", "6.5.0", "7.1.50", "7.1.5-nightly", "8.5.2+test", "7.1.6", "8.5.3", "7.1", ""} {
		if tidbGroupSetRelease("5.7.25-TiDB-v"+v) != (v == "7.1.5" || v == "8.5.2") {
			t.Fatal(v)
		}
	}
	if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, Spec{}, CountRequest{}, TiDBPreview{UnorderedGroupSetCount: true}); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
}

func TestTiDBGroupSetCount(t *testing.T) {
	for _, reason := range []string{"empty", "hit", "bad-direction", "sort", "wrong-index", "lookup", "wrong-range", "no-limit", "extra-range", "missed-end", "repeat", "unexpected-seed", "slow-discovery", "pressure", "bounds", "late-hit", "bad-date", "dirty", "duplicate", "changed", "interrupt", "ambiguous", "read", "continuation", "unknown-end"} {
		t.Run(reason, func(t *testing.T) {
			p, first, _ := progressFixture(t)
			p.highGroup = first.fields[0]
			p.Count = Count{State: "unavailable"}
			p.firstRead = 8 * time.Second
			p.Spec.TiDBScan.RequestsPerSec = 1000
			v := TiDBPreview{ProbeHighGroup: true, ProbeGroupDate: true, ProbeFirstDate: true, ExtendFirstGroupSeek: true, FirstGroupReadTimeout: p.firstRead, GroupDiscoveryTimeout: 10 * time.Second, UseRemainingGroupBudget: true, UnorderedFirstRangeCount: true, UnorderedGroupSetCount: true}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			l := newTiDBLimiter(p.Spec.TiDBScan, 3*time.Second, nil)
			if reason == "pressure" {
				l.penalty = 4
			}
			sets, concurrency, ordinary, reverse, ordered, explained := 0, 0, 0, 0, 0, 0
			var prepared string
			conn := newScriptConn(t, &mysqlScript{query: func(s string, args []driver.NamedValue) (driver.Rows, error) {
				if s == "SELECT @@SESSION.tidb_distsql_scan_concurrency" {
					concurrency++
					return mysqlRows("concurrency", []driver.Value{"15"}), nil
				}
				alt := strings.Contains(s, " IN (")
				desc := strings.Contains(s, " DESC LIMIT")
				page := strings.Contains(s, "`id` <= ?")
				next := strings.Contains(s, "`ts` >= ?")
				if alt {
					if !strings.HasSuffix(s, "WHERE `g` IN (?,?) AND `ts` < ? AND `id` <= ? LIMIT ?") || len(args) != 5 || args[0].Value != "early" || args[1].Value != "middle" || args[2].Value != "2026-01-02" || args[3].Value != int64(9) || args[4].Value != int64(1) {
						t.Fatal("range mismatch", s, args)
					}
				}
				if strings.HasPrefix(s, "EXPLAIN ") {
					access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
					bound, order, op := `["","middle"), ("middle",+inf]`, ", keep order:true", "Limit_1"
					if desc {
						bound = `["",+inf]`
						if len(args) == 2 {
							bound = `["","` + args[1].Value.(string) + `")`
						}
						order += ", desc"
						if reason == "bad-direction" {
							order = ", keep order:true"
						}
						if reason == "missed-end" && reverse == 2 {
							bound = `["","a")`
						}
					} else if alt {
						if ordered != 2 {
							t.Fatal("ordered entries missing", ordered)
						}
						prepared = strings.TrimPrefix(s, "EXPLAIN ")
						explained++
						order = ", keep order:false"
						bound = `["early" -inf,"early" "2026-01-02"), ["middle" -inf,"middle" "2026-01-02")`
						switch reason {
						case "sort":
							op = "TopN_2"
						case "lookup":
							op = "IndexLookUp_2"
						case "no-limit":
							op = "Projection_2"
						case "wrong-index":
							access += "x"
						case "wrong-range":
							bound = strings.Split(bound, ", ")[0]
						case "extra-range":
							bound += ", [1,2]"
						case "ambiguous":
							return nil, errors.New("lost explain")
						}
					} else if page {
						if !strings.Contains(s, "ORDER BY") {
							t.Fatal("unordered fallback", s)
						}
						g := args[0].Value.(string)
						bound = `["` + g + `" -inf,"` + g + `" "2026-01-02")`
						ordered++
						if next {
							bound = `["` + g + `" "2025-02-01","` + g + `" "2026-01-02")`
							if reason == "continuation" {
								order = ", keep order:false"
							}
						}
					}
					return mysqlRows("id,access object,operator info", []driver.Value{op, "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, "range:" + bound + order}), nil
				}
				if desc {
					reverse++
					if reason == "slow-discovery" {
						l.stats.MaxLatency = tidbSlowScan
					}
					if reason == "unknown-end" && reverse == 3 {
						return nil, context.DeadlineExceeded
					}
					if reverse > 2 {
						return mysqlRows("g"), nil
					}
					g := "middle"
					if reason == "unexpected-seed" {
						g = "z"
					}
					if reverse == 2 && reason != "repeat" {
						g = "early"
					}
					return mysqlRows("g", []driver.Value{g}), nil
				}
				if !alt {
					if page {
						ordinary++
					}
					return mysqlRows("g,ts"), nil
				}
				if !page || s != prepared || reverse != 3 || explained != 1 || concurrency != 1 {
					t.Fatal("missing full proof")
				}
				sets++
				row := []driver.Value{"middle", "2025-02-01", "8"}
				switch reason {
				case "empty":
					return mysqlRows("g,ts,id"), nil
				case "bounds":
					row[2] = "10"
				case "late-hit":
					row[0] = "early"
				case "bad-date":
					row[1] = "2026-01-02"
				case "dirty":
					row[1] = "2025-02-30"
				case "duplicate":
					return mysqlRows("g,ts,id", row, row), nil
				case "changed":
					row[0] = "other"
				case "interrupt":
					cancel()
				case "read":
					return nil, context.DeadlineExceeded
				}
				return mysqlRows("g,ts,id", row), nil
			}})
			err := p.countGroups(ctx, conn, l, 1, v)
			if sets > 1 || concurrency > 1 || p.probeHit || p.successorPage != 0 {
				t.Fatal("repeated or persisted", sets, concurrency)
			}
			switch reason {
			case "empty", "hit", "late-hit":
				if err != nil || sets != 1 || ordinary != 0 || (reason == "empty" && (p.Count.State != "exact" || p.Count.Rows != 0)) || (reason != "empty" && (p.Count.State != "at_least" || p.Count.Rows != 1 || ordered != 3)) {
					t.Fatal("count", err, p.Count, sets, ordinary)
				}
			case "repeat", "bounds", "bad-date", "dirty", "duplicate", "changed", "interrupt", "ambiguous", "read", "continuation", "unknown-end":
				if err == nil || ordinary != 0 || p.Count.State != "unavailable" {
					t.Fatal("converted failure", err, p.Count, ordinary)
				}
			default:
				if err != nil || sets != 0 || ordinary == 0 || p.Count.State != "exact" || p.Count.Rows != 0 {
					t.Fatal("ordered fallback", err, sets, ordinary, p.Count)
				}
			}
		})
	}
}

func TestTiDBGroupSetWithProgressHint(t *testing.T) {
	for _, singleEnd := range []bool{false, true} {
		name := "progress-hint"
		if singleEnd {
			name = "single-end-hint"
		}
		t.Run(name, func(t *testing.T) {
			p, first, _ := progressFixture(t)
			p.highGroup = first.fields[0]
			p.firstGroup = first.fields[0]
			p.Count = Count{State: "unavailable"}
			p.firstRead = 8 * time.Second
			p.Spec.TiDBScan.RequestsPerSec = 1000
			v := TiDBPreview{
				FirstGroup:               &TiDBFirstGroup{singleEnd: singleEnd, progress: !singleEnd},
				ProbeHighGroup:           true,
				ProbeGroupDate:           true,
				ProbeFirstDate:           true,
				ExtendFirstGroupSeek:     true,
				FirstGroupReadTimeout:    p.firstRead,
				GroupDiscoveryTimeout:    10 * time.Second,
				UseRemainingGroupBudget:  true,
				UnorderedFirstRangeCount: true,
				UnorderedGroupSetCount:   true,
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			l := newTiDBLimiter(p.Spec.TiDBScan, 3*time.Second, nil)
			sets, reverse := 0, 0
			conn := newScriptConn(t, &mysqlScript{query: func(s string, args []driver.NamedValue) (driver.Rows, error) {
				if s == "SELECT @@SESSION.tidb_distsql_scan_concurrency" {
					return mysqlRows("concurrency", []driver.Value{"15"}), nil
				}
				alt := strings.Contains(s, " IN (")
				desc := strings.Contains(s, " DESC LIMIT")
				page := strings.Contains(s, "`id` <= ?")
				if strings.HasPrefix(s, "EXPLAIN ") {
					access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
					bound, order := `["","middle"), ("middle",+inf]`, ", keep order:true"
					if desc {
						bound = `["",+inf]`
						if len(args) == 2 {
							bound = `["","` + args[1].Value.(string) + `")`
						}
						order += ", desc"
					} else if alt {
						order = ", keep order:false"
						bound = `["early" -inf,"early" "2026-01-02"), ["middle" -inf,"middle" "2026-01-02")`
					} else if page {
						g := args[0].Value.(string)
						bound = `["` + g + `" -inf,"` + g + `" "2026-01-02")`
					}
					return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, "range:" + bound + order}), nil
				}
				if desc {
					reverse++
					switch reverse {
					case 1:
						return mysqlRows("g", []driver.Value{"middle"}), nil
					case 2:
						return mysqlRows("g", []driver.Value{"early"}), nil
					default:
						return mysqlRows("g"), nil
					}
				}
				if alt {
					sets++
					return mysqlRows("g,ts,id"), nil
				}
				return mysqlRows("g,ts"), nil
			}})
			groups, done, err := p.previewGroupSet(ctx, conn, l, 1, &v)
			if err != nil {
				t.Fatal(err)
			}
			if singleEnd {
				if done || sets != 0 || len(groups) != 0 {
					t.Fatalf("singleEnd must skip previewGroupSet: done=%v sets=%d groups=%d", done, sets, len(groups))
				}
			} else {
				if !done || sets != 1 || len(groups) != 2 || p.Count.State != "exact" || p.Count.Rows != 0 {
					t.Fatalf("progress hint should allow previewGroupSet after verified timeout: done=%v sets=%d groups=%d count=%+v", done, sets, len(groups), p.Count)
				}
			}
		})
	}
}
