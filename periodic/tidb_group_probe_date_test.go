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

func TestTiDBGroupDateProbe(t *testing.T) {
	ctx := context.Background()
	if _, err := (TiDBEngine{}).PlanWithPreview(ctx, nil, groupSpec(), CountRequest{}, TiDBPreview{ProbeGroupDate: true}); !errors.Is(err, ErrPlan) {
		t.Fatal("unexpected group preview without date prefix", err)
	}
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"g", "ts"}
	p.GroupColumns = []TiDBGroupColumn{{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}}, {Column: p.Time}}
	for _, tc := range []struct {
		name  string
		first driver.Value
		empty bool
		fail  bool
	}{
		{"equal", "2026-01-02", true, false},
		{"newer", "2026-01-02T01:02:03", true, false},
		{"older", "2026-01-01", false, false},
		{"null", nil, false, false},
		{"bad_date", "2026-02-30", false, false},
		{"disabled", "2026-01-02", false, false},
		{"runtime", "2026-01-02", false, false},
		{"unordered", "2026-01-02", false, false},
		{"seek_error", "2026-01-02", false, true},
		{"explain_error", "2026-01-02", false, true},
		{"wrong_shape", "2026-01-02", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads, explains int
			c := newScriptConn(t, &mysqlScript{query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
				dates := strings.Contains(q, " ORDER BY `g`, `ts` LIMIT 1")
				if dates != strings.Contains(q, " `g`, `ts` FROM ") || len(a) != 1 || a[0].Value != "" {
					t.Fatal("bad seek", q)
				}
				if strings.HasPrefix(q, "EXPLAIN ") {
					explains++
					if tc.name == "explain_error" {
						return nil, errors.New("explain failed")
					}
					order := "true"
					if dates && tc.name == "unordered" {
						order = "false"
					}
					access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
					return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, `range:["",+inf], keep order:` + order}), nil
				}
				reads++
				if reads > 1 {
					t.Fatal("unexpected seek retry")
				}
				if tc.name == "seek_error" {
					return nil, errors.New("read failed")
				}
				if dates != (tc.name != "disabled" && tc.name != "runtime" && tc.name != "unordered") {
					t.Fatal("wrong projection")
				}
				if dates && tc.name != "wrong_shape" {
					return mysqlRows("g,ts", []driver.Value{"a", tc.first}), nil
				}
				return mysqlRows("g", []driver.Value{"a"}), nil
			}})
			opt := &TiDBPreview{ProbeGroupDate: tc.name != "disabled"}
			if tc.name == "runtime" {
				opt = nil
			}
			l := newTiDBLimiter(p.Spec.TiDBScan, time.Second, nil)
			pos, err := p.nextGroup(ctx, c, l, nil, opt, nil)
			if tc.fail {
				if err == nil || pos != nil || explains != 1 || tc.name == "explain_error" && reads != 0 {
					t.Fatal("unexpected fallback", err)
				}
				return
			}
			if err != nil || pos == nil || pos.emptyPreview != tc.empty || reads != 1 || explains != 1 && tc.name != "unordered" || tc.name == "unordered" && explains != 2 {
				t.Fatal("probe", err, pos, reads, explains)
			}
			restored, err := p.decodePosition(pos.cursor())
			if err != nil || restored.emptyPreview || restored.fields[0] != (sql.NullString{String: "a", Valid: true}) {
				t.Fatal("preview escaped into cursor", err)
			}
		})
	}
}

func TestTiDBFirstGroupSeekBudget(t *testing.T) {
	for _, mode := range []string{"enabled", "disabled", "null", "successor", "short", "runtime", "fallback", "failed"} {
		t.Run(mode, func(t *testing.T) {
			p := dateFixture(t)
			p.Index, p.Prefix = "by_time", []string{"g", "ts"}
			p.GroupColumns = []TiDBGroupColumn{{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}, Nullable: mode == "null"}, {Column: p.Time}}
			p.Spec.TiDBScan.GroupReadTimeout = 5 * time.Second
			l := newTiDBLimiter(p.Spec.TiDBScan, 3*time.Second, nil)
			v := &TiDBPreview{ProbeHighGroup: true, ProbeGroupDate: true, GroupDiscoveryTimeout: 10 * time.Second, FirstGroupReadTimeout: 8 * time.Second, ExtendFirstGroupSeek: mode != "disabled"}
			ctx := context.Background()
			if mode == "short" {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, time.Second)
				defer stop()
			}
			var prev *tidbPosition
			if mode == "runtime" {
				v = nil
			}
			if mode == "successor" {
				prev = &tidbPosition{ordinal: 1}
				prev.fields[0] = sql.NullString{String: "a", Valid: true}
			}
			var reads, explains int
			c := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, q string) {
					until, ok := op.Deadline()
					limit, hint := 5*time.Second, "5000"
					if mode == "enabled" || mode == "short" || mode == "failed" || mode == "fallback" && strings.Contains(q, "ORDER BY `g`, `ts`") {
						limit, hint = 8*time.Second, "8000"
					}
					if mode == "runtime" || strings.HasPrefix(q, "EXPLAIN ") {
						limit = 3 * time.Second
					}
					if mode == "short" {
						limit = time.Second
					}
					if !ok || !strings.Contains(q, "MAX_EXECUTION_TIME("+hint+")") || time.Until(until) > limit || limit == 8*time.Second && time.Until(until) <= 5*time.Second {
						t.Fatalf("unexpected deadline %v on %s", time.Until(until), q)
					}
				},
				query: func(q string, args []driver.NamedValue) (driver.Rows, error) {
					if strings.HasPrefix(q, "EXPLAIN ") {
						explains++
						order, r := "true", `["",+inf]`
						switch mode {
						case "null":
							r = "[NULL,NULL]"
						case "successor":
							r = `("a",+inf]`
						case "fallback":
							if explains == 1 {
								order = "false"
							}
						}
						access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
						return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, "range:" + r + ", keep order:" + order}), nil
					}
					reads++
					switch mode {
					case "failed":
						return nil, context.DeadlineExceeded
					case "null":
						return mysqlRows("g,ts", []driver.Value{nil, "2025-01-01"}), nil
					case "runtime", "fallback":
						return mysqlRows("g", []driver.Value{"b"}), nil
					}
					return mysqlRows("g,ts", []driver.Value{"b", "2025-01-01"}), nil
				},
			})
			pos, err := p.nextGroup(ctx, c, l, prev, v, nil)
			wantExplains := 1
			if mode == "fallback" {
				wantExplains++
			}
			if (err != nil) != (mode == "failed") || (pos == nil) != (mode == "failed") || reads != 1 || explains != wantExplains {
				t.Fatal("wrong seek or retry", err, reads, explains)
			}
		})
	}
}

func TestTiDBFirstGroupSeekRequiresExistingBudgets(t *testing.T) {
	for _, mode := range []string{"no scan", "no high group", "no date", "short discovery", "short read", "no page budget", "too long"} {
		s := groupSpec()
		s.TiDBScan.GroupReadTimeout = 5 * time.Second
		s.TiDBScan.FirstPageReadTimeout = 5 * time.Second
		s.TiDBScan.GroupDatePrefix = true
		s.TiDBScan.SampleFromHigh = true
		v := TiDBPreview{ProbeHighGroup: true, HighReadTimeout: 8 * time.Second, ProbeGroupDate: true, GroupDiscoveryTimeout: 10 * time.Second, FirstGroupReadTimeout: 8 * time.Second, ExtendFirstGroupSeek: true}
		switch mode {
		case "no scan":
			s.TiDBScan = nil
		case "no high group":
			v.ProbeHighGroup = false
		case "no date":
			v.ProbeGroupDate = false
		case "short discovery":
			v.GroupDiscoveryTimeout = 7 * time.Second
		case "short read":
			s.TiDBScan.GroupReadTimeout = time.Second
		case "no page budget":
			v.FirstGroupReadTimeout = 0
		case "too long":
			v.FirstGroupReadTimeout = 9 * time.Second
		}
		if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, s, CountRequest{Cap: 1, Timeout: 10 * time.Second}, v); !errors.Is(err, ErrBudget) {
			t.Fatal(mode, err)
		}
	}
}
