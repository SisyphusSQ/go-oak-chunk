package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestTiDBProbeLaterGroup(t *testing.T) {
	if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, Spec{}, CountRequest{}, TiDBPreview{ProbeLaterGroup: true}); !errors.Is(err, ErrBudget) {
		t.Fatal("unbounded probe", err)
	}
	base, row, c := progressFixture(t)
	earlier := base.FirstGroupHint(c)
	row.ordinal = 2
	row.fields[0].String = "next"
	c.Key = row.cursor().Key
	adjacent := base.ProgressGroupHint(c, earlier)
	if adjacent == nil || adjacent.later.Valid || adjacent.split != earlier.split {
		t.Fatal("extra probe on an adjacent group")
	}
	row.ordinal = 3
	c.Key = row.cursor().Key
	h := base.ProgressGroupHint(c, adjacent)
	if h == nil || h.later != row.fields[0] || h.split != earlier.split || h.date.Valid {
		t.Fatal("wrong names")
	}
	// A later receipt replaces the optional probe, never the first split.
	row.fields[0].String = "other"
	c.Key = row.cursor().Key
	chain := base.ProgressGroupHint(c, h)
	if chain == nil || chain.later != row.fields[0] || chain.split != earlier.split || h.later.String != "next" {
		t.Fatal("stale later name")
	}
	for _, mode := range []string{"hit", "gone", "miss", "bad plan", "dirty", "ceiling", "date", "missing", "extra", "read error", "cancel", "invalid continuation", "cap", "opt out", "stale", "cold", "wide", "earlier"} {
		t.Run(mode, func(t *testing.T) {
			p := base
			cfg := *p.Spec.TiDBScan
			p.Spec.TiDBScan = &cfg
			cfg.RequestsPerSec, cfg.MaxGroups = 1000, 4
			if mode == "cap" {
				cfg.MaxGroups = 3
			}
			p.firstRead, p.firstGroup = 8*time.Second, h.forPlan(p)
			hint := *h
			if mode == "stale" {
				hint.shape += "changed"
			}
			opts := TiDBPreview{FirstGroup: &hint, FirstGroupReadTimeout: p.firstRead, GroupDiscoveryTimeout: 10 * time.Second, ProbeGroupDate: true, ProbeProgress: true, ExtendFirstGroupSeek: true, ExtendProgressSeek: true, UseProgressTailBudget: true, UseRemainingGroupBudget: mode != "cold", ReverseProgressTail: true, ProbeLaterGroup: mode != "opt out"}
			capRows := int64(1)
			if mode == "wide" {
				capRows = 2
			}
			p.Count = Count{State: "unavailable"}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			tail := []string{"z", "next", "moved"}
			if mode == "gone" {
				tail = []string{"z", "moved"}
			}
			var reads, probes, ordinary int
			var plans []string
			stopped := errors.New("ordinary discovery")
			q := newScriptConn(t, &mysqlScript{query: func(stmt string, args []driver.NamedValue) (driver.Rows, error) {
				explain := strings.HasPrefix(stmt, "EXPLAIN ")
				desc := strings.Contains(stmt, " DESC")
				g := args[0].Value.(string)
				probe := strings.Contains(stmt, "FROM (SELECT ")
				page := strings.Contains(stmt, "`id` <= ?")
				continuation := strings.Contains(stmt, "`ts` >= ?")
				if strings.Contains(stmt, "FOR UPDATE") {
					t.Fatal("locked during preview")
				}
				if probe && (!desc || len(args) != 3 || g != "next" || args[1].Value != tidbCutoff(p.Plan) || fmt.Sprint(args[2].Value) != string(p.HighKey[0]) ||
					!strings.HasSuffix(stmt, "WHERE `g` = ? AND `ts` < ? ORDER BY `g` DESC, `ts` DESC LIMIT 1) AS recent WHERE `id` <= ?") ||
					!strings.Contains(stmt, "MAX_EXECUTION_TIME(5000)") || reads != len(tail)+1) {
					t.Fatal("probe before complete discovery or wrong predicate", stmt)
				}
				if explain {
					bound := ""
					switch {
					case page:
						floor := "-inf"
						if continuation {
							floor = strconv.Quote(args[1].Value.(string))
						}
						bound = "[" + strconv.Quote(g) + " " + floor + "," + strconv.Quote(g) + " " + strconv.Quote(tidbCutoff(p.Plan)) + ")"
						if !probe {
							plans = append(plans, g)
						}
						if probe && mode == "bad plan" || continuation && mode == "invalid continuation" {
							bound = "wrong"
						}
					case g == "":
						bound = `["","middle")`
					default:
						upper := "+inf]"
						if len(args) == 2 {
							upper = strconv.Quote(args[1].Value.(string)) + ")"
						}
						bound = "(" + strconv.Quote(g) + "," + upper
					}
					order := ", keep order:true"
					if desc {
						order += ", desc"
					}
					access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
					return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, "range:" + bound + order}), nil
				}
				if g == "" {
					if mode == "earlier" {
						return mysqlRows("g,ts", []driver.Value{"a", "2025-01-01"}), nil
					}
					return mysqlRows("g,ts"), nil
				}
				if !page {
					if !desc {
						return nil, stopped
					}
					reads++
					if reads > len(tail) {
						return mysqlRows("g"), nil
					}
					return mysqlRows("g", []driver.Value{tail[reads-1]}), nil
				}
				candidate := []driver.Value{"2025-01-01", "6"}
				if !probe {
					ordinary++
					if g == "moved" {
						return mysqlRows("ts,id", candidate), nil
					}
					return mysqlRows("ts,id"), nil
				}
				probes++
				switch mode {
				case "read error":
					return nil, errors.New("lost probe")
				case "cancel":
					cancel()
					return nil, context.Canceled
				case "miss":
					return mysqlRows("ts,id"), nil
				case "ceiling":
					candidate[1] = "999999999"
				case "missing":
					candidate[1] = nil
				case "dirty":
					candidate[0] = "2025-02-29"
				case "date":
					candidate[0] = tidbCutoff(p.Plan)
				case "extra":
					return mysqlRows("ts,id", candidate, candidate), nil
				}
				return mysqlRows("ts,id", candidate), nil
			}})
			limiter := newTiDBLimiter(&cfg, 3*time.Second, nil)
			err := p.countGroups(ctx, q, limiter, capRows, opts)
			switch mode {
			case "hit":
				if err != nil || !p.probeHit || probes != 1 || ordinary != 0 || p.Count.State != "at_least" || p.Count.Rows != 1 || limiter.stats.Groups != 4 || strings.Join(plans, ",") != "middle,moved,next,next" {
					t.Fatal(err, p.Count, plans, limiter.stats, probes, ordinary)
				}
			case "miss", "gone", "bad plan":
				if err != nil || p.probeHit || p.Count.Rows != 1 || p.Count.State != "at_least" || ordinary != 2 || (probes == 1) != (mode == "miss") {
					t.Fatal("skipped an earlier group", err, ordinary, probes)
				}
			case "cap":
				if !errors.Is(err, errTiDBGroups) || probes != 0 || ordinary != 0 {
					t.Fatal("cap", err)
				}
			case "opt out", "cold", "stale", "wide", "earlier":
				if err == nil || reads+probes+ordinary != 0 {
					t.Fatal("unexpected reverse discovery", err)
				}
			default:
				if err == nil || ordinary != 0 || probes != 1 || p.probeHit || p.Count.Rows != 0 || p.Count.State != "unavailable" {
					t.Fatal("unsafe fallback", err, probes, ordinary, p.Count)
				}
			}
		})
	}
}
