package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestTiDBSuccessorBudget(t *testing.T) {
	p, _, c := progressFixture(t)
	p.firstRead, p.continued = 8*time.Second, true
	req := TiDBRequest{UseFreshGroupReadTimeout: true, UseContinuedGroupReadTimeout: true, UseSuccessorReadBudget: true, Plan: p, NextNumber: 1, Remaining: Limits{Statement: 5 * time.Second}}
	for _, mode := range []string{"enabled", "default", "fresh off", "continuation off", "not continued", "restored", "resume", "nonzero", "released", "short", "single", "missing", "excess", "exact", "date index", "other plan", "no preview", "short group"} {
		t.Run(mode, func(t *testing.T) {
			r, plan := req, p
			scan := *p.Spec.TiDBScan
			plan.Spec.TiDBScan = &scan
			stats := *p.ScanStats
			r.Plan.ScanStats = &stats
			switch mode {
			case "default":
				r.UseSuccessorReadBudget = false
			case "fresh off":
				r.UseFreshGroupReadTimeout = false
			case "continuation off":
				r.UseContinuedGroupReadTimeout = false
			case "not continued":
				plan.continued = false
			case "restored":
				data, err := json.Marshal(p)
				var fresh TiDBPlan
				if err != nil || json.Unmarshal(data, &fresh) != nil {
					t.Fatal("plan encoding")
				}
				r.Plan = fresh
			case "resume":
				r.Resume = &c
			case "nonzero":
				r.Confirmed = 1
			case "released":
				r.NextNumber++
			case "short":
				r.Remaining.Statement--
			case "single":
				stats.Groups = 1
			case "missing":
				r.Plan.ScanStats = nil
			case "excess":
				stats.Groups = int64(scan.MaxGroups) + 1
			case "exact":
				plan.Count.State = "exact"
			case "date index":
				plan.GroupColumns = p.GroupColumns[1:]
			case "other plan":
				plan.GroupColumns = nil
			case "no preview":
				plan.firstRead = 0
			case "short group":
				scan.GroupReadTimeout--
			}
			budget := r.successorBudget(plan)
			want := tidbSuccessorBudget{}
			if mode == "enabled" {
				want = tidbSuccessorBudget{groups: 3, extra: 3 * time.Second}
			}
			if budget != want {
				t.Fatalf("got %+v, want %+v", budget, want)
			}
		})
	}
}

func TestTiDBFreshSuccessorBoundaries(t *testing.T) {
	base, _, _ := progressFixture(t)
	for _, mode := range []string{"valid", "single", "missing first", "different first", "unordered", "ordinal", "unsafe name", "duplicate", "too many"} {
		t.Run(mode, func(t *testing.T) {
			p := base
			cfg := *p.Spec.TiDBScan
			cfg.MaxGroups = 3
			p.Spec.TiDBScan = &cfg
			groups := make([]tidbPosition, 3)
			for i, name := range []string{"a", "b", "c"} {
				groups[i].ordinal = i + 1
				groups[i].fields[0] = sql.NullString{Valid: true, String: name}
			}
			p.firstGroup = groups[0].fields[0]
			switch mode {
			case "single":
				groups = groups[:1]
			case "missing first":
				p.firstGroup = sql.NullString{}
			case "different first":
				p.firstGroup.String = "earlier"
			case "unordered":
				groups[2].fields[0].String = "aa"
			case "ordinal":
				groups[1].ordinal++
			case "unsafe name":
				groups[1].fields[0].String = "b,"
			case "duplicate":
				groups[1].fields[0].String = "a"
			case "too many":
				cfg.MaxGroups = 2
			}
			p.rememberSuccessors(groups)
			if mode != "valid" {
				if len(p.successorSplits) != 0 {
					t.Fatal("kept invalid boundaries")
				}
				return
			}
			groups[1].fields[0].String = "changed"
			if len(p.successorSplits) != 3 || p.successorSplits[1].String != "b" {
				t.Fatal("aliased a boundary")
			}
		})
	}
}

func TestTiDBSuccessorGap(t *testing.T) {
	p, _, _ := progressFixture(t)
	p.firstRead, p.continued = 8*time.Second, true
	p.successorPage = 2
	p.successorSplits = []sql.NullString{{String: "a", Valid: true}, {String: "c", Valid: true}, {String: "d", Valid: true}}
	for _, mode := range []string{"empty", "inserted", "wrong order", "wrong bound", "explain error", "read timeout", "out of range", "equal split", "lower", "released", "changed predecessor", "positive", "short", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			prior := tidbPosition{ordinal: 1}
			prior.fields[0] = p.successorSplits[0]
			c := Cursor{Number: 1}
			var explains, reads, gaps, released int
			switch mode {
			case "changed predecessor":
				prior.fields[0].String = "aa"
			case "positive":
				c.Confirmed = 1
			case "released":
				released = 1
			case "short":
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, time.Second)
				defer stop()
			case "cancelled":
				cancel()
			}
			conn := newScriptConn(t, &mysqlScript{
				query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
					gap := strings.HasSuffix(q, "WHERE `g` > ? AND `g` < ? ORDER BY `g` LIMIT 1")
					if len(a) == 0 || a[0].Value != prior.fields[0].String || gap && (len(a) != 2 || a[1].Value != "c") || !gap && (len(a) != 1 || !strings.HasSuffix(q, "WHERE `g` > ? ORDER BY `g` LIMIT 1")) {
						t.Error("range changed")
						return nil, ErrCandidate
					}
					if strings.HasPrefix(q, "EXPLAIN ") {
						explains++
						access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
						bound := "range:(" + p.groupLiteral(prior.fields[0]) + ",+inf]"
						if gap {
							gaps++
							if mode == "explain error" {
								return nil, context.DeadlineExceeded
							}
							if mode != "wrong bound" {
								bound = `range:("a","c")`
							}
						}
						return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, bound + ", keep order:" + strconv.FormatBool(!gap || mode != "wrong order")}), nil
					}
					reads++
					switch mode {
					case "empty":
						return mysqlRows("g"), nil
					case "out of range":
						return mysqlRows("g", []driver.Value{"d"}), nil
					case "equal split":
						return mysqlRows("g", []driver.Value{"c"}), nil
					case "lower":
						return mysqlRows("g", []driver.Value{"a"}), nil
					case "read timeout":
						return nil, context.DeadlineExceeded
					}
					return mysqlRows("g", []driver.Value{"b"}), nil
				},
			})
			r := tidbRun{mysqlRun: &mysqlRun{conn: conn, released: released}, plan: p, limiter: newTiDBLimiter(p.Spec.TiDBScan, 5*time.Second, nil), successors: tidbSuccessorBudget{groups: 3, extra: 3 * time.Second}}
			pos, err := r.seekNextGroup(ctx, &c, &prior)
			wantGaps, wantExplains, wantReads := 1, 1, 1
			want := "b"
			switch mode {
			case "empty":
				want = "c"
			case "positive", "changed predecessor", "released", "short":
				wantGaps = 0
			case "wrong order", "wrong bound":
				wantExplains = 2
			case "cancelled":
				want, wantGaps, wantExplains, wantReads = "", 0, 0, 0
			case "explain error":
				want, wantReads = "", 0
			case "read timeout", "out of range", "equal split", "lower":
				want = ""
			}
			if gaps != wantGaps || reads != wantReads || explains != wantExplains || prior.seekSplit.Valid || prior.seekBudget != 0 ||
				(err != nil) != (want == "") || (pos == nil) != (want == "") || pos != nil && (pos.fields[0].String != want || pos.ordinal != 2 || pos.seekSplit.Valid || pos.seekBudget != 0) {
				t.Fatal("unexpected seek", gaps, explains, reads, err)
			}
			if r.plan.successorPage != 0 {
				t.Fatal("reused witness after a changed seek or a read")
			}
			if pos != nil {
				d := time.Duration(0)
				if mode == "empty" {
					d = 8 * time.Second
				}
				decoded, err := p.decodePosition(pos.cursor())
				hint := "MAX_EXECUTION_TIME(" + strconv.FormatInt(max(d, 5*time.Second).Milliseconds(), 10) + ")"
				if err != nil || decoded.pageBudget != 0 || pos.pageBudget != d || !strings.Contains(p.datePageSelect(*pos), hint) {
					t.Fatal("wrong successor page budget", err, pos.pageBudget, p.datePageSelect(*pos))
				}
			}
		})
	}
}

func TestTiDBSuccessorPage(t *testing.T) {
	const second = time.Second
	for _, tc := range []struct {
		mode        string
		extra, want time.Duration
	}{
		{"fresh", 3 * second, 8 * second},
		{"partly spent", 2500 * time.Millisecond, 7 * second},
		{"no whole second", 999 * time.Millisecond, 5 * second},
		{"off", 3 * second, 5 * second},
		{"earlier group", 3 * second, 5 * second},
		{"missing order", 3 * second, 8 * second},
		{"read failed", 3 * second, 8 * second},
		{"invalid date", 3 * second, 8 * second},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			p, _, _ := progressFixture(t)
			p.firstRead, p.continued, p.successorPage = 8*second, true, 5
			for _, g := range []string{"a", "b", "c", "d", "e", "f"} {
				p.successorSplits = append(p.successorSplits, sql.NullString{String: g, Valid: true})
			}
			if tc.mode == "off" {
				p.successorPage = 0
			}
			if tc.mode == "earlier group" {
				p.successorPage = 6
			}
			prev := tidbPosition{ordinal: 4}
			prev.fields[0] = p.successorSplits[3]
			c := prev.cursor()
			c.Number = 4
			var plans, reads int
			conn := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, q string) {
					if !strings.Contains(q, "ORDER BY `g`, `ts` LIMIT ?") {
						return
					}
					deadline, ok := op.Deadline()
					want := tc.want
					if strings.HasPrefix(q, "EXPLAIN ") {
						want = 5 * second
					}
					d := time.Until(deadline)
					if !ok || d > want || d < want-500*time.Millisecond || !strings.Contains(q, "MAX_EXECUTION_TIME("+strconv.FormatInt(tc.want.Milliseconds(), 10)+")") {
						t.Fatal("unexpected page timeout", d, q)
					}
				},
				query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
					page := strings.Contains(q, "ORDER BY `g`, `ts` LIMIT ?")
					bound, ordered := `("d","e")`, true
					if tc.extra < second {
						bound = `("d",+inf]`
					}
					if page {
						if len(a) != 4 || a[0].Value != "e" || a[1].Value != tidbCutoff(p.Plan) || a[3].Value != int64(2) {
							t.Fatal("wrong page range")
						}
						bound = `["e" -inf,"e" ` + strconv.Quote(tidbCutoff(p.Plan)) + ")"
						ordered = tc.mode != "missing order"
					}
					if strings.HasPrefix(q, "EXPLAIN ") {
						plans++
						access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
						return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:2"}, []driver.Value{"IndexRangeScan_2", access, "range:" + bound + ", keep order:" + strconv.FormatBool(ordered)}), nil
					}
					if !page {
						if tc.extra < second {
							return mysqlRows("g", []driver.Value{"e"}), nil
						}
						return mysqlRows("g"), nil
					}
					reads++
					switch tc.mode {
					case "read failed":
						return nil, context.DeadlineExceeded
					case "invalid date":
						return mysqlRows("ts,id", []driver.Value{"2025-02-29", "1"}), nil
					}
					return mysqlRows("ts,id"), nil
				},
			})
			r := tidbRun{mysqlRun: &mysqlRun{conn: conn}, plan: p, limiter: newTiDBLimiter(p.Spec.TiDBScan, 5*second, nil), successors: tidbSuccessorBudget{groups: 6, extra: tc.extra}}
			page, err := r.readGroup(context.Background(), &c, 2)
			fail := tc.mode == "missing order" || tc.mode == "read failed" || tc.mode == "invalid date"
			wantReads := 1
			if tc.mode == "missing order" {
				wantReads = 0
			}
			if plans != 2 || reads != wantReads ||
				(err != nil) != fail || r.scanOnly == fail || r.plan.successorPage == 5 || r.successors.extra != tc.extra {
				t.Fatal("unexpected group read", plans, reads, r.scanOnly, err)
			}
			if tc.mode == "invalid date" && !errors.Is(err, ErrTiDBISODate) {
				t.Fatal("invalid date accepted", err)
			}
			if !fail && (len(page) != 1 || string(page[0].Key[0]) != "end/5") {
				t.Fatal("wrong checkpoint")
			}
		})
	}
}

func TestTiDBSuccessorLimit(t *testing.T) {
	ctx := context.Background()
	budget := tidbSuccessorBudget{groups: 6, extra: 3 * time.Second}
	prev := tidbPosition{ordinal: 2}
	prev.fields[0] = sql.NullString{String: "a", Valid: true}
	c := Cursor{Number: 2}
	if budget.limit(ctx, nil, nil) != 0 || budget.limit(ctx, &Cursor{Number: 1}, &prev) != 0 ||
		budget.limit(ctx, &Cursor{Number: 2, Confirmed: 1}, &prev) != 0 ||
		budget.limit(ctx, &c, &tidbPosition{ordinal: 2}) != 0 {
		t.Fatal("non-strict or nonempty predecessor")
	}
	row := prev
	row.id = []byte("2")
	if budget.limit(ctx, &c, &row) != 0 {
		t.Fatal("extended a continuation")
	}
	beyond := prev
	beyond.ordinal = 6
	if budget.limit(ctx, &Cursor{Number: 6}, &beyond) != 0 {
		t.Fatal("extended an unobserved ordinal")
	}
	for _, tc := range []struct{ elapsed, want time.Duration }{
		{time.Second, 8 * time.Second}, {5 * time.Second, 8 * time.Second}, {5400 * time.Millisecond, 7 * time.Second},
		{5800 * time.Millisecond, 6 * time.Second}, {5900 * time.Millisecond, 0}, {10 * time.Second, 0},
	} {
		budget.charge(tc.elapsed)
		if got := budget.limit(ctx, &c, &prev); got != tc.want || budget.extra < 0 {
			t.Fatalf("after %s got %s want %s", tc.elapsed, got, tc.want)
		}
	}
}

func TestTiDBSuccessorRead(t *testing.T) {
	p, _, _ := progressFixture(t)
	for _, mode := range []string{"enabled", "off", "short", "after release", "cancelled", "read error", "no order", "not greater", "empty"} {
		t.Run(mode, func(t *testing.T) {
			budget := tidbSuccessorBudget{groups: 5, extra: 3 * time.Second}
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			want := 8 * time.Second
			released := 0
			switch mode {
			case "off":
				budget = tidbSuccessorBudget{}
				want = 5 * time.Second
			case "short":
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, time.Second)
				defer stop()
				want = 5 * time.Second
			case "after release":
				released = 1
				want = 5 * time.Second
			case "cancelled":
				cancel()
			}
			var explains, reads int
			conn := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, q string) {
					until, ok := op.Deadline()
					if !ok || !strings.Contains(q, "MAX_EXECUTION_TIME("+strconv.FormatInt(want.Milliseconds(), 10)+")") ||
						!strings.HasSuffix(q, "WHERE `g` > ? ORDER BY `g` LIMIT 1") {
						t.Fatal("unexpected budget or range", q)
					}
					d := want
					if strings.HasPrefix(q, "EXPLAIN ") {
						d = 5 * time.Second
					}
					if mode == "short" {
						d = time.Second
					}
					if remaining := time.Until(until); remaining > d || remaining < d-500*time.Millisecond {
						t.Fatalf("duration %s, want %s", remaining, d)
					}
				},
				query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
					if len(a) != 1 || a[0].Value != "a" {
						t.Fatal("strict lower bound changed")
					}
					if strings.HasPrefix(q, "EXPLAIN ") {
						explains++
						access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
						return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, `range:("a",+inf], keep order:` + strconv.FormatBool(mode != "no order")}), nil
					}
					reads++
					switch mode {
					case "read error":
						return nil, context.DeadlineExceeded
					case "not greater":
						return mysqlRows("g", []driver.Value{"a"}), nil
					case "empty":
						return mysqlRows("g"), nil
					}
					return mysqlRows("g", []driver.Value{"b"}), nil
				},
			})
			l := newTiDBLimiter(p.Spec.TiDBScan, 5*time.Second, nil)
			run := tidbRun{mysqlRun: &mysqlRun{conn: conn, released: released}, plan: p, limiter: l, successors: budget}
			prev := tidbPosition{ordinal: 4}
			prev.fields[0] = sql.NullString{String: "a", Valid: true}
			copyPrev := prev
			c := Cursor{Number: 4}
			got, err := run.seekNextGroup(ctx, &c, &prev)
			wantReads, wantExplains := 1, 1
			fail := mode == "read error" || mode == "not greater" || mode == "cancelled" || mode == "no order"
			if mode == "cancelled" {
				wantExplains = 0
				wantReads = 0
			}
			if mode == "no order" {
				wantReads = 0
			}
			if fail != (err != nil) || reads != wantReads || explains != wantExplains || l.stats.Requests != int64(wantReads+wantExplains) ||
				(got == nil) != (fail || mode == "empty") || got != nil && (got.ordinal != 5 || got.fields[0].String != "b" || got.seekBudget != 0) ||
				prev.seekBudget != 0 || copyPrev.ordinal != prev.ordinal || prev.fields != copyPrev.fields || mode == "cancelled" && !errors.Is(err, context.Canceled) {
				t.Fatalf("got position=%t, err=%v, reads=%d, explains=%d", got != nil, err, reads, explains)
			}
		})
	}
}
