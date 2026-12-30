package periodic

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestTiDBUnorderedCount(t *testing.T) {
	testTiDBUnorderedCount(t, "endpoint")
}

func TestTiDBFirstRangeCount(t *testing.T) {
	for _, path := range []string{"date", "singleton"} {
		t.Run(path, func(t *testing.T) { testTiDBUnorderedCount(t, path) })
	}
}

func testTiDBUnorderedCount(t *testing.T, path string) {
	for _, mode := range []string{"empty", "late", "disabled", "receipt", "shape", "ceiling-group", "config", "excess", "bad-plan", "reverse", "lookup", "mismatch", "bad-entry", "bad-next", "explain", "cancel", "timeout", "above", "dirty", "double", "pressure", "slow", "slow check", "slow config"} {
		if path != "endpoint" && (mode == "receipt" || mode == "shape" || mode == "ceiling-group") {
			continue // only the endpoint protocol uses a saved hint
		}
		t.Run(mode, func(t *testing.T) {
			p, first, receipt := progressFixture(t)
			p.ScanStats.Groups = 1
			end := tidbPosition{ordinal: 1}
			end.fields[0] = first.fields[0]
			receipt.Key = end.cursor().Key
			h := p.SingleGroupEndHint(receipt)
			if h == nil {
				t.Fatal("hint")
			}
			p.firstGroup, p.highGroup, p.dateOnly = h.split, h.split, true
			p.firstRead = 8 * time.Second
			p.Spec.TiDBScan.RequestsPerSec = 1000
			p.Count = Count{State: "unavailable"}
			v := TiDBPreview{ProbeHighGroup: true, ProbeGroupDate: true, ProbeFirstDate: true, ExtendFirstGroupSeek: true,
				FirstGroupReadTimeout: p.firstRead, GroupDiscoveryTimeout: 10 * time.Second, UseRemainingGroupBudget: true, UnorderedSingleGroupCount: mode != "disabled", FirstGroup: h}
			switch mode {
			case "receipt":
				v.FirstGroup = nil
			case "shape":
				h.shape += "-"
			case "ceiling-group":
				p.firstGroup.String = "previous"
			}
			plain := path == "date"
			if path != "endpoint" {
				v.FirstGroup, p.firstGroup.Valid, p.dateOnly = nil, false, false
				v.ProbeDateIndex, v.UseRemainingDateIndexBudget = true, true
				v.UnorderedSingleGroupCount, v.UnorderedFirstRangeCount = false, mode != "disabled"
			}
			if plain {
				p.Prefix, p.GroupColumns = []string{"ts"}, p.GroupColumns[1:]
				p.highGroup.Valid = false
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			var ordered, unordered, settings, plans int
			var l *tidbLimiter
			var checked string
			c := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, q string) {
					d, ok := op.Deadline()
					if !ok || d.After(deadline) {
						t.Fatal("outside the preview deadline")
					}
					if !strings.Contains(q, "`id` <= ?") {
						return
					}
					var hint int
					if _, err := fmt.Sscanf(strings.TrimPrefix(q, "EXPLAIN "), "SELECT /*+ MAX_EXECUTION_TIME(%d) */", &hint); err != nil || hint <= 0 || hint > 10000 {
						t.Fatal("bad read hint", hint, err)
					}
				},
				query: func(s string, args []driver.NamedValue) (driver.Rows, error) {
					if s == "SELECT @@SESSION.tidb_distsql_scan_concurrency" {
						settings++
						if mode == "slow config" {
							l.stats.MaxLatency = tidbSlowScan
						}
						if mode == "config" {
							return nil, errors.New("denied")
						}
						n := "15"
						if mode == "excess" {
							n = "16"
						}
						return mysqlRows("concurrency", []driver.Value{n}), nil
					}
					page := strings.Contains(s, "`id` <= ?")
					alt := page && !strings.Contains(s, " ORDER BY ")
					next := strings.Contains(s, "`ts` >= ?")
					if alt && plain && (!strings.HasSuffix(s, "WHERE `ts` < ? AND `id` <= ? LIMIT ?") || len(args) != 3 || args[0].Value != "2026-01-02" || args[1].Value != int64(9) || args[2].Value != int64(1)) {
						t.Fatal("changed date predicate", s, args)
					}
					if alt && !plain && (!strings.HasSuffix(s, "WHERE `g` = ? AND `ts` < ? AND `id` <= ? LIMIT ?") || len(args) != 4 || args[0].Value != "middle" || args[1].Value != "2026-01-02" || args[2].Value != int64(9) || args[3].Value != int64(1)) {
						t.Fatal("changed predicate", s, args)
					}
					if strings.HasPrefix(s, "EXPLAIN ") {
						access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
						bound, order, op := `["","middle"), ("middle",+inf]`, ", keep order:true", "Limit_1"
						if page {
							bound = `["middle" -inf,"middle" "2026-01-02")`
							if next {
								bound = `["middle" "2025-02-01","middle" "2026-01-02")`
							}
							if plain {
								access = "table:" + p.Spec.Target.Table + ", index:by_time(ts)"
								bound = strings.ReplaceAll(bound, `"middle" `, "")
							}
							switch {
							case alt:
								checked = strings.TrimPrefix(s, "EXPLAIN ")
								plans++
								if mode == "slow check" {
									l.stats.MaxLatency = tidbSlowScan
								}
								order = ", keep order:false"
								switch mode {
								case "explain":
									return nil, errors.New("unavailable")
								case "bad-plan":
									bound += ", [1,2]"
								case "reverse":
									order += ", desc"
								case "lookup":
									op = "IndexLookUp_3"
								case "mismatch":
									order = ", keep order:true"
								}
							case mode == "bad-entry" || next && mode == "bad-next":
								order = ", keep order:false"
							}
						}
						return mysqlRows("id,access object,operator info", []driver.Value{op, "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, "range:" + bound + order}), nil
					}
					if !page {
						return mysqlRows("g,ts"), nil
					}
					if !alt {
						ordered++
						return mysqlRows("ts,id"), nil
					}
					if checked != s {
						t.Fatal("missing plan verification")
					}
					unordered++
					row := []driver.Value{"2025-02-01", "8"}
					switch mode {
					case "cancel":
						cancel()
					case "timeout":
						return nil, context.DeadlineExceeded
					case "double":
						return mysqlRows("ts,id", row, row), nil
					case "dirty":
						row[0] = "2025-02-31"
					case "above":
						row[1] = "10"
					case "late", "bad-next":
					default:
						return mysqlRows("ts,id"), nil
					}
					return mysqlRows("ts,id", row), nil
				}})
			l = newTiDBLimiter(p.Spec.TiDBScan, 3*time.Second, nil)
			l.countProbe = &tidbCountProbe{stage: "shape"}
			p.countProbe = l.countProbe
			if mode == "pressure" {
				l.penalty = 8
			}
			if mode == "slow" {
				l.stats.MaxLatency = tidbSlowScan
			}
			err := p.countGroups(ctx, c, l, 1, v)
			stage, peak := p.CountProbe()
			want := ""
			switch mode {
			case "pressure", "slow", "slow check", "slow config":
				want = "pressure"
			case "excess", "config":
				want = "concurrency"
			case "bad-plan", "reverse", "lookup", "mismatch", "explain":
				want = "plan"
			case "empty", "late", "timeout", "cancel", "double", "dirty", "above":
				want = "single"
			}
			if want != "" && stage != want || strings.HasPrefix(mode, "slow") && peak < tidbSlowScan {
				t.Fatalf("decision %s peak %v, expected %s", stage, peak, want)
			}
			raw, marshalErr := json.Marshal(p)
			var saved TiDBPlan
			if marshalErr != nil || json.Unmarshal(raw, &saved) != nil || saved.countProbe != nil {
				t.Fatal("transient probe escaped")
			}
			check := func(config, explain, ordinary, alternate int, state string, failed bool) {
				t.Helper()
				if settings != config || plans != explain || ordered != ordinary || unordered != alternate || p.probeHit || p.Count.State != state || failed != (err != nil) {
					t.Fatal("unexpected path", settings, plans, ordered, unordered, p.Count, err)
				}
			}
			switch mode {
			case "disabled", "receipt", "shape", "ceiling-group", "pressure", "slow":
				check(0, 0, 1, 0, "exact", false)
			case "config":
				check(1, 0, 0, 0, "unavailable", true)
			case "excess", "slow config":
				check(1, 0, 1, 0, "exact", false)
			case "bad-plan", "reverse", "lookup", "mismatch", "slow check":
				check(1, 1, 1, 0, "exact", false)
			case "bad-entry":
				check(0, 0, 0, 0, "unavailable", true)
			case "explain":
				check(1, 1, 0, 0, "unavailable", true)
			case "cancel", "timeout", "above", "dirty", "double", "bad-next":
				check(1, 1, 0, 1, "unavailable", true)
			case "late":
				check(1, 1, 0, 1, "at_least", false)
				if p.Count.Rows != 1 {
					t.Fatal("lost positive witness")
				}
			case "empty":
				check(1, 1, 0, 1, "exact", false)
				if p.Count.Rows != 0 {
					t.Fatal("invented witness")
				}
			}
		})
	}
}

func TestTiDBUnorderedCountRequiresBudget(t *testing.T) {
	for _, v := range []TiDBPreview{
		{UnorderedSingleGroupCount: true, ProbeFirstDate: true}, {UnorderedSingleGroupCount: true},
		{UnorderedFirstRangeCount: true, ProbeHighGroup: true, ProbeFirstDate: true},
		{UnorderedFirstRangeCount: true},
	} {
		if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, Spec{}, CountRequest{}, v); !errors.Is(err, ErrBudget) {
			t.Fatal("admission", err)
		}
	}
}

func TestTiDBFirstRangeRequiresFullPosition(t *testing.T) {
	p, first, _ := progressFixture(t)
	p.highGroup = first.fields[0]
	p.Count = Count{}
	full := tidbPosition{ordinal: 1, lastPreview: true, fullPreview: time.Second}
	full.fields[0] = first.fields[0]
	if !p.canCountFirstRange(full, false) {
		t.Fatal("full position")
	}
	for _, mode := range []string{"probe", "cursor", "group", "later", "gap", "date", "empty", "budget", "hit", "filter", "count", "ceiling"} {
		a, pos := p, full
		switch mode {
		case "probe":
			pos.probeDate = first.fields[0]
		case "cursor":
			pos.id = []byte("4")
		case "group":
			pos.fields[0].Valid = false
		case "later":
			pos.ordinal = 2
		case "gap":
			pos.lastPreview = false
		case "date":
			pos.fields[1] = first.fields[0]
		case "empty":
			pos.emptyPreview = true
		case "budget":
			pos.fullPreview = 0
		case "hit":
			a.probeHit = true
		case "filter":
			a.Spec.Filters = []Filter{{}}
		case "count":
			a.Count.Rows = 1
		case "ceiling":
			a.highGroup.String += "-other"
		}
		if a.canCountFirstRange(pos, false) {
			t.Fatal(mode)
		}
	}
}
