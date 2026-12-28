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
			pos, err := p.nextGroup(ctx, c, l, nil, opt)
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
