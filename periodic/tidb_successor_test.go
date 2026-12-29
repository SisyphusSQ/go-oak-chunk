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
