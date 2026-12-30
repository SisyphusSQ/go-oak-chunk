package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestTiDBProgressPreview(t *testing.T) {
	ctx := context.Background()
	if _, err := (TiDBEngine{}).PlanWithPreview(ctx, nil, Spec{}, CountRequest{}, TiDBPreview{ProbeProgress: true}); !errors.Is(err, ErrBudget) {
		t.Fatal("unexpected preview without the read guards", err)
	}
	if _, err := (TiDBEngine{}).PlanWithPreview(ctx, nil, Spec{}, CountRequest{}, TiDBPreview{ExtendProgressSeek: true}); !errors.Is(err, ErrBudget) {
		t.Fatal("extended successor without progress", err)
	}
	for _, invalid := range []TiDBPreview{{UseProgressTailBudget: true}, {UseProgressTailBudget: true, ExtendProgressSeek: true}} {
		if _, err := (TiDBEngine{}).PlanWithPreview(ctx, nil, Spec{}, CountRequest{}, invalid); !errors.Is(err, ErrBudget) {
			t.Fatal("unbounded progress tail", err)
		}
	}
	base, first, c := progressFixture(t)
	first.id = nil
	first.fields[1].Valid = false
	c.Key = first.cursor().Key
	hint := base.ProgressGroupHint(c, nil)
	if hint == nil {
		t.Fatal("no split")
	}
	for _, mode := range []string{"hit", "extended", "short", "tail", "remaining", "cold", "disabled", "ordinary", "stale", "wide", "before", "above", "null", "recent", "bad date", "missing id", "invalid id", "unsupported", "first plan", "next plan", "continuation", "read error", "tail error", "stopped", "group limit"} {
		t.Run(mode, func(t *testing.T) {
			p := base
			cfg := *p.Spec.TiDBScan
			p.Spec.TiDBScan = &cfg
			cfg.RequestsPerSec = 1000
			if mode == "group limit" {
				cfg.MaxGroups = 1
			}
			p.firstRead = 8 * time.Second
			p.firstGroup = hint.forPlan(p)
			p.Count = Count{State: "unavailable"}
			h := *hint
			if mode == "ordinary" {
				h.progress = false
			}
			if mode == "stale" {
				h.shape += "changed"
			}
			preview := TiDBPreview{ProbeGroupDate: true, ProbeProgress: mode != "disabled", ExtendFirstGroupSeek: true, FirstGroupReadTimeout: p.firstRead, GroupDiscoveryTimeout: 10 * time.Second, FirstGroup: &h}
			preview.ExtendProgressSeek = preview.ProbeProgress && mode != "hit"
			preview.UseProgressTailBudget = mode != "hit" && mode != "extended" && mode != "disabled"
			preview.UseRemainingGroupBudget = mode != "cold"
			capRows := int64(1)
			if mode == "wide" {
				capRows = 2
			}
			budget := 10 * time.Second
			if mode == "remaining" {
				budget = 7200 * time.Millisecond
			}
			if mode == "short" {
				budget = time.Second
			}
			ctx, cancel := context.WithTimeout(ctx, budget)
			defer cancel()
			var reads, extended, plans, full, advance int
			observe := func(op context.Context, q string) {
				if strings.HasPrefix(q, "EXPLAIN ") || !strings.Contains(q, "WHERE `g` > ?") {
					return
				}
				want := 5 * time.Second
				if mode != "hit" && strings.Contains(q, " `g`, `ts`, `id` FROM ") && reads == 1 {
					want = 8 * time.Second
				}
				if reads == 2 {
					switch mode {
					case "tail", "tail error", "stopped", "first plan", "next plan", "continuation":
						want = 8 * time.Second
					case "remaining":
						// Round down and never spend the rest of the outer deadline.
						hint, _, _ := strings.Cut(strings.SplitN(q, "MAX_EXECUTION_TIME(", 2)[1], ")")
						ms, err := strconv.Atoi(hint)
						if err != nil || ms%100 != 0 || ms <= 5000 || ms >= 7200 {
							t.Fatal("outside remaining budget", hint)
						}
						want = time.Duration(ms) * time.Millisecond
					}
				}
				if !strings.Contains(q, "MAX_EXECUTION_TIME("+strconv.FormatInt(want.Milliseconds(), 10)+")") {
					t.Error("wrong successor hint", q)
				}
				want = min(want, budget)
				until, ok := op.Deadline()
				if left := time.Until(until); !ok || left > want || left < want-time.Second {
					t.Error("wrong successor budget", left, want)
				}
			}
			conn := newScriptConn(t, &mysqlScript{observeSQL: observe, query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
				explain := strings.HasPrefix(q, "EXPLAIN ")
				expanded := strings.Contains(q, " `g`, `ts`, `id` FROM ")
				g := a[0].Value.(string)
				page := strings.Contains(q, "`id` <= ?")
				next := strings.Contains(q, "`ts` >= ?")
				if explain {
					bound := ""
					if page {
						plans++
						floor := "-inf"
						if next {
							floor = strconv.Quote(a[1].Value.(string))
							advance++
						}
						bound = "[" + strconv.Quote(g) + " " + floor + "," + strconv.Quote(g) + " " + strconv.Quote(tidbCutoff(p.Plan)) + ")"
						if mode == "first plan" && g == "middle" || mode == "next plan" && g == "next" && !next || mode == "continuation" && next {
							bound = "wrong"
						}
					} else if g == "" {
						bound = `["","middle")`
					} else {
						bound = "(" + strconv.Quote(g) + ",+inf]"
						if mode == "unsupported" && expanded {
							bound = "wrong"
						}
					}
					access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
					return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, "range:" + bound + ", keep order:true"}), nil
				}
				if page {
					full++
					if g == "next" && mode != "above" && mode != "recent" && mode != "null" {
						return mysqlRows("ts,id", []driver.Value{"2025-02-02", "7"}), nil
					}
					return mysqlRows("ts,id"), nil
				}
				reads++
				if g == "" {
					if mode == "before" {
						return mysqlRows("g,ts", []driver.Value{"early", "2026-02-03"}), nil
					}
					return mysqlRows("g,ts"), nil
				}
				if g == "next" {
					if mode == "tail error" {
						return nil, errors.New("late failure")
					}
					if mode == "stopped" {
						cancel()
					}
					return mysqlRows("g,ts"), nil
				}
				if !expanded {
					if strings.Contains(q, " `g`, `ts` FROM ") {
						return mysqlRows("g,ts", []driver.Value{"next", "2025-02-02"}), nil
					}
					return mysqlRows("g", []driver.Value{"next"}), nil
				}
				extended++
				if !strings.Contains(q, " ORDER BY `g`, `ts` LIMIT 1") || g != "middle" {
					t.Fatal(q)
				}
				var date, id driver.Value = "2025-02-02", "7"
				switch mode {
				case "above":
					id = "10"
				case "null":
					date = nil
				case "recent":
					date = tidbCutoff(p.Plan)
				case "bad date":
					date = "2025-02-29"
				case "missing id":
					id = nil
				case "invalid id":
					id = "oops"
				case "read error":
					return nil, errors.New("failure")
				}
				return mysqlRows("g,ts,id", []driver.Value{"next", date, id}), nil
			}})
			l := newTiDBLimiter(p.Spec.TiDBScan, 3*time.Second, nil)
			err := p.countGroups(ctx, conn, l, capRows, preview)
			switch mode {
			case "hit", "extended", "short", "tail", "remaining", "cold":
				if err != nil || !p.probeHit || p.Count.Rows != 1 || p.Count.State != "at_least" || reads != 3 || extended != 1 || plans != 3 || advance != 1 || full != 0 {
					t.Fatal("unsafe short cut", err, p.Count, reads, extended, plans, advance, full)
				}
			case "read error", "tail error", "stopped", "first plan", "next plan", "continuation", "missing id", "invalid id", "bad date", "group limit":
				if err == nil || p.probeHit || p.Count.Rows != 0 || full != 0 {
					t.Fatal("unexpected fallback", err, p.Count)
				}
				if mode == "bad date" && !errors.Is(err, ErrTiDBISODate) {
					t.Fatal("lost invalid date", err)
				}
			default:
				if err != nil || p.probeHit || full < 1 {
					t.Fatal("miss must scan", err, p.Count, full)
				}
				if (mode == "disabled" || mode == "stale" || mode == "ordinary" || mode == "before" || mode == "wide") && extended != 0 {
					t.Fatal("unexpected projection")
				}
				if (mode == "above" || mode == "null" || mode == "recent") && (p.Count.Rows != 0 || p.Count.State != "exact") {
					t.Fatal("unexpected proof", p.Count)
				}
			}
		})
	}
}
