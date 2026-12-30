package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestTiDBFirstDatePage(t *testing.T) {
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"g", "ts"}
	p.GroupColumns = []TiDBGroupColumn{{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}}, {Column: p.Time}}
	p.firstGroup = sql.NullString{String: "middle", Valid: true}
	p.Spec.TiDBScan.FirstPageReadTimeout = 5 * time.Second
	p.firstRead = 8 * time.Second
	h := &TiDBFirstGroup{target: p.Spec.Target, shape: p.Shape, index: p.Index, column: "g", split: p.firstGroup, date: sql.NullString{String: "2025-02-01", Valid: true}}
	pos := tidbPosition{ordinal: 1}
	pos.fields[0] = p.firstGroup
	pos.probeDate = h.probeDate(p, pos, 1)
	if !pos.probeDate.Valid || h.probeDate(p, pos, 2).Valid {
		t.Fatal("wrong cap")
	}
	for _, mode := range []string{"stale", "cold", "earlier", "null", "later", "empty", "invalid", "cutoff", "resume"} {
		candidate, split, next := p, *h, pos
		switch mode {
		case "stale":
			split.shape += "changed"
		case "cold":
			candidate.firstGroup = sql.NullString{}
		case "earlier":
			next.fields[0].String = "early"
		case "null":
			next.fields[0] = sql.NullString{}
		case "later":
			next.ordinal++
		case "empty":
			next.emptyPreview = true
		case "invalid":
			split.date.String = "2025-02-29"
		case "cutoff":
			split.date.String = tidbCutoff(p.Plan)
		case "resume":
			next.id = []byte("6")
		}
		if split.probeDate(candidate, next, 1).Valid {
			t.Fatal("unexpected split", mode)
		}
	}
	for _, tc := range []struct {
		name                   string
		requests, subset, full int
		fail                   bool
	}{
		{"hit", 3, 1, 0, false}, {"miss", 4, 1, 1, false}, {"remaining", 4, 1, 1, false}, {"bad_range", 3, 0, 1, false},
		{"bad_base", 1, 0, 0, true}, {"bad_explain", 2, 0, 0, true}, {"error", 3, 1, 0, true}, {"earlier", 3, 1, 0, true}, {"invalid", 3, 1, 0, true},
		{"cancel", 3, 1, 0, true}, {"run", 2, 0, 1, false}, {"short_parent", 3, 1, 0, false}, {"second_group", 2, 0, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			next := pos
			want := 8 * time.Second
			if tc.name == "remaining" {
				next.fullPreview = 9300 * time.Millisecond
			}
			if tc.name == "short_parent" {
				short, stop := context.WithTimeout(ctx, time.Second)
				defer stop()
				ctx, want = short, time.Second
			}
			if tc.name == "second_group" {
				next.ordinal = 2
				want = 5 * time.Second
			}
			var full, subset int
			c := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, q string) {
					d, ok := op.Deadline()
					left := time.Until(d)
					if !ok {
						t.Fatal("missing deadline")
					}
					if strings.HasPrefix(q, "EXPLAIN ") {
						if left > 5*time.Second {
							t.Fatal("long EXPLAIN")
						}
						return
					}
					if tc.name == "remaining" && !strings.Contains(q, "`ts` >= ?") {
						want = next.fullPreview
					}
					if left > want || left < want-500*time.Millisecond {
						t.Fatal("read deadline", left, want)
					}
				},
				query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
					hint := "8000"
					if tc.name == "remaining" && !strings.Contains(q, "`ts` >= ?") {
						hint = "9300"
					}
					if next.ordinal != 1 {
						hint = "5000"
					}
					if !strings.Contains(q, "MAX_EXECUTION_TIME("+hint+")") || !strings.Contains(q, "`id` <= ?") || a[0].Value != "middle" || a[len(a)-2].Value != int64(9) || a[len(a)-1].Value != int64(1) {
						t.Fatal(q)
					}
					sub := strings.Contains(q, "`ts` >= ?")
					if sub && (len(a) != 5 || a[1].Value != h.date.String) {
						t.Fatal("bad probe")
					}
					if strings.HasPrefix(q, "EXPLAIN ") {
						lo := "-inf"
						if sub {
							if tc.name == "bad_explain" {
								return nil, errors.New("failed explain")
							}
							lo = `"2025-02-01"`
							if tc.name == "bad_range" {
								lo = "-inf"
							}
						} else if tc.name == "bad_base" {
							lo = "NULL"
						}
						access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
						return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, `range:["middle" ` + lo + `,"middle" "2026-01-02"), keep order:true`}), nil
					}
					date := "2025-01-01"
					if sub {
						subset++
						date = h.date.String
						switch tc.name {
						case "miss", "remaining":
							return mysqlRows("ts,id"), nil
						case "error":
							return nil, errors.New("read failure")
						case "earlier":
							date = "2025-01-31"
						case "invalid":
							date = "2025-02-29"
						case "cancel":
							cancel()
							return mysqlRows("ts,id"), nil
						}
					} else {
						full++
					}
					return mysqlRows("ts,id", []driver.Value{date, int64(7)}), nil
				},
			})
			l := newTiDBLimiter(p.Spec.TiDBScan, 5*time.Second, nil)
			plan := p
			page, err := plan.groupPage(ctx, c, l, next, 1, tc.name != "run")
			if plan.probeHit != (tc.name == "hit" || tc.name == "short_parent") {
				t.Fatal("wrong first-group probe evidence", plan.probeHit)
			}
			if (err != nil) != tc.fail || !tc.fail && len(page) != 1 || int(l.stats.Requests) != tc.requests || full != tc.full || subset != tc.subset {
				t.Fatal("wrong candidate path", err, len(page), l.stats.Requests, full, subset)
			}
		})
	}
}

func TestTiDBFirstDateLimits(t *testing.T) {
	s := groupSpec()
	cfg := s.TiDBScan
	cfg.GroupDatePrefix = true
	cfg.FirstPageReadTimeout = 5 * time.Second
	for _, d := range []time.Duration{-time.Second, 4 * time.Second, 5 * time.Second, 5*time.Second + time.Microsecond, 8*time.Second + time.Millisecond} {
		if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, s, CountRequest{}, TiDBPreview{FirstGroupReadTimeout: d}); !errors.Is(err, ErrBudget) {
			t.Fatal("invalid duration", d, err)
		}
	}
	cfg.FirstPageReadTimeout = time.Second
	if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, s, CountRequest{}, TiDBPreview{FirstGroupReadTimeout: 8 * time.Second}); !errors.Is(err, ErrBudget) {
		t.Fatal("short page", err)
	}
	if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, s, CountRequest{}, TiDBPreview{ProbeFirstDate: true}); !errors.Is(err, ErrPlan) {
		t.Fatal("unverified plan", err)
	}
}

// A successful narrow preview measures the subset, not the price of reading
// the original prefix again. Only confirmed progress may replace that signal.
func TestTiDBFirstDateCostAfterFastPreview(t *testing.T) {
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"g", "ts"}
	p.GroupColumns = []TiDBGroupColumn{{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}}, {Column: p.Time}}
	p.Spec.TiDBScan.PageRows = 4
	p.ScanStats = &TiDBScanStats{Groups: 2, MaxLatency: tidbSlowScan - 1}
	digest, err := p.digest()
	if err != nil {
		t.Fatal(err)
	}
	p.Digest = digest
	pos := tidbPosition{ordinal: 1, id: []byte("6")}
	pos.fields[0] = sql.NullString{String: "middle", Valid: true}
	pos.fields[1] = sql.NullString{String: "2025-02-01", Valid: true}
	c := Cursor{Version: p.Version, Digest: p.Digest, RunID: "previous", Number: 2, Confirmed: 4, Key: pos.cursor().Key}
	if h := p.FirstGroupHint(c); h == nil || h.date.Valid {
		t.Fatal("fast single-page scan must retain only its group")
	}
	p.ScanStats.Groups = 1
	if p.SingleGroupDateHint(c) != nil {
		t.Fatal("unexpected probe for a fast single page")
	}
	p.ScanStats.MaxLatency = tidbSlowScan
	only := p.SingleGroupDateHint(c)
	if only == nil || !only.dateOnly || only.date != pos.fields[1] || p.FirstGroupHint(c) != nil {
		t.Fatal("slow single group needs a date without a discovery split")
	}
	g := &TiDBGroupProgress{target: p.Spec.Target, shape: p.Shape, index: p.Index, column: p.GroupColumns[0], group: sql.NullString{String: "next", Valid: true}, later: true}
	if g.FirstGroupHint(only) != nil {
		t.Fatal("date-only evidence became a historical split")
	}
	p.ScanStats.Groups, p.ScanStats.MaxLatency = 2, tidbSlowScan-1
	c.Confirmed++
	h := p.FirstGroupHint(c)
	if h == nil || h.date != pos.fields[1] {
		t.Fatal("fast preview discarded the probe date after multi-page progress")
	}
	p.firstGroup = h.forPlan(p)
	pos.id = nil
	if h.probeDate(p, pos, 1) != pos.fields[1] || h.probeDate(p, pos, 2).Valid {
		t.Fatal("wrong preview scope")
	}
	for _, mode := range []string{"no receipt", "foreign plan", "another group", "unverified date"} {
		cursor := c
		cursor.Key = append([][]byte(nil), c.Key...)
		switch mode {
		case "no receipt":
			cursor.Confirmed = 0
		case "foreign plan":
			cursor.Digest = "other"
		case "another group":
			cursor.Key[0] = []byte("row/2")
		case "unverified date":
			cursor.Key[2] = []byte("\x012025-02-29")
		}
		if p.FirstGroupHint(cursor) != nil {
			t.Fatal(mode)
		}
		p.ScanStats.Groups = 1
		if p.SingleGroupDateHint(cursor) != nil {
			t.Fatal("single group", mode)
		}
		p.ScanStats.Groups = 2
	}
}

func TestTiDBProbedGroupRead(t *testing.T) {
	base := dateFixture(t)
	base.Index, base.Prefix = "by_time", []string{"g", "ts"}
	base.GroupColumns = []TiDBGroupColumn{{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}}, {Column: base.Time}}
	base.firstGroup = sql.NullString{String: "middle", Valid: true}
	base.Spec.TiDBScan.FirstPageReadTimeout = 5 * time.Second
	base.firstRead, base.probeHit = 8*time.Second, true
	start := tidbPosition{ordinal: 1}
	start.fields[0] = base.firstGroup
	for _, tc := range []string{"hit", "shared", "extended", "short preview", "limited run", "near deadline", "short run", "not opted in", "earlier_group", "null", "short", "continuation", "later", "off", "cancel", "invalid", "timeout"} {
		t.Run(tc, func(t *testing.T) {
			r := &tidbRun{plan: base}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			pos := start
			want := 12 * time.Second
			hint := "MAX_EXECUTION_TIME(12000)"
			if tc != "hit" {
				r.plan.continued = true
				r.plan.previewDeadline = time.Now().Add(4 * time.Second)
			}
			switch tc {
			case "extended":
				r.extendFirst = true
				r.plan.previewDeadline = time.Now().Add(7 * time.Second)
				want, hint = 18*time.Second, "MAX_EXECUTION_TIME(18000)"
			case "short preview":
				r.extendFirst = true
				want, hint = 14*time.Second, "MAX_EXECUTION_TIME(14000)"
			case "limited run":
				r.extendFirst = true
				r.plan.previewDeadline = time.Now().Add(7 * time.Second)
				shorter, stop := context.WithTimeout(ctx, 16*time.Second)
				defer stop()
				ctx = shorter
				want, hint = 14*time.Second, "MAX_EXECUTION_TIME(14000)"
			case "shared":
				want, hint = 14*time.Second, "MAX_EXECUTION_TIME(14000)"
			case "near deadline":
				r.plan.previewDeadline = time.Now().Add(1500 * time.Millisecond)
			case "short run":
				shorter, stop := context.WithTimeout(ctx, 13*time.Second)
				defer stop()
				ctx = shorter
			case "not opted in":
				r.plan.continued = false
			case "invalid", "timeout", "cancel":
				want, hint = 14*time.Second, "MAX_EXECUTION_TIME(14000)"
			case "earlier_group":
				pos.fields[0].String = "early"
			case "null":
				pos.fields[0] = sql.NullString{}
			case "short":
				ctx2, stop := context.WithTimeout(ctx, 10*time.Second)
				defer stop()
				ctx = ctx2
			case "continuation":
				pos.id = []byte("7")
			case "later":
				pos.ordinal++
			case "off":
				r.plan.probeHit = false
			}
			p := r.groupReadPlan(ctx, pos)
			if r.groupReadPlan(ctx, start).firstRead != 8*time.Second || r.plan.probeHit {
				t.Fatal("allowance reused on a second attempt")
			}
			hit := tc == "hit" || tc == "shared" || tc == "near deadline" || tc == "short run" || tc == "not opted in" || r.extendFirst
			if !hit && tc != "invalid" && tc != "timeout" && tc != "cancel" {
				if p.firstRead != 8*time.Second {
					t.Fatal("unexpected extension")
				}
				return
			}
			reads := 0
			c := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, q string) {
					end, ok := op.Deadline()
					left := time.Until(end)
					if !ok || strings.HasPrefix(q, "EXPLAIN ") && left > 5*time.Second || strings.HasPrefix(q, "SELECT ") && (left > want || left < want-500*time.Millisecond) {
						t.Error("statement budget", left)
					}
				},
				query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
					if !strings.Contains(q, hint) || strings.Contains(q, ">=") || len(a) != 4 || a[0].Value != "middle" || a[1].Value != "2026-01-02" || a[2].Value != int64(9) || a[3].Value != int64(1) {
						t.Error("changed initial bounds", q)
					}
					if strings.HasPrefix(q, "EXPLAIN ") {
						access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
						return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, `range:["middle" -inf,"middle" "2026-01-02"), keep order:true`}), nil
					}
					reads++
					date := "2024-01-01"
					switch tc {
					case "invalid":
						date = "2025-02-29"
					case "timeout":
						return nil, context.DeadlineExceeded
					case "cancel":
						cancel()
					}
					return mysqlRows("ts,id", []driver.Value{date, int64(7)}), nil
				},
			})
			l := newTiDBLimiter(base.Spec.TiDBScan, 5*time.Second, nil)
			page, err := p.groupPage(ctx, c, l, pos, 1, false)
			if reads != 1 || l.stats.Requests != 2 || hit != (err == nil) || hit && len(page) != 1 || tc == "invalid" && !errors.Is(err, ErrTiDBISODate) || tc == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatal("full prefix result", err, reads, l.stats.Requests)
			}
		})
	}
}
