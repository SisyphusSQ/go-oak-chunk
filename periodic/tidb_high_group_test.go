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

func TestTiDBHighGroupSeek(t *testing.T) {
	ctx := context.Background()
	if _, err := (TiDBEngine{}).PlanWithPreview(ctx, nil, Spec{}, CountRequest{}, TiDBPreview{ProbeHighGroup: true}); !errors.Is(err, ErrPlan) {
		t.Fatal(err)
	}
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"g", "ts"}
	p.GroupColumns = []TiDBGroupColumn{{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}}, {Column: p.Time}}
	for _, bad := range []string{"", "a ", "a/b", "a\x00", "a\"", "a\\", strings.Repeat("x", 129)} {
		p.highGroup = sql.NullString{String: bad, Valid: true}
		if p.groupHint().Valid {
			t.Fatal("unsuitable probe")
		}
	}
	p.highGroup = sql.NullString{String: "m", Valid: true}
	for _, tc := range []struct {
		name, first, want string
		bad               bool
		requests          int64
	}{
		{"only", "", "m", false, 2}, {"runtime", "", "m", false, 2}, {"lower", "b", "b", false, 2}, {"higher", "z", "m", false, 2},
		{"equal", "m", "", true, 2}, {"invalid", "m ", "", true, 2}, {"null", "", "", true, 2},
		{"read_error", "", "", true, 2}, {"explain_error", "", "", true, 1},
		{"extra", "b", "b", false, 3}, {"missing", "b", "b", false, 3}, {"order", "z", "z", false, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
			c := newScriptConn(t, &mysqlScript{query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
				rest := strings.Contains(q, "AND `g` <> ?")
				if len(a) == 0 || a[0].Value != "" || rest && (len(a) != 2 || a[1].Value != "m") || !rest && len(a) != 1 || strings.Contains(q, "\"m\"") {
					t.Fatal("unsafe parameter binding")
				}
				if strings.HasPrefix(q, "EXPLAIN ") {
					r := "[\"\",+inf]"
					order := "true"
					if rest {
						r = "[\"\",\"m\"), (\"m\",+inf]"
						switch tc.name {
						case "extra":
							r += ", [0,1]"
						case "missing":
							r = "[\"\",\"m\")"
						case "order":
							order = "false"
						case "explain_error":
							return nil, errors.New("read failed")
						}
					}
					return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, "range:" + r + ", keep order:" + order}), nil
				}
				if rest != (tc.requests == 2) {
					t.Fatal("unexpected probe")
				}
				if tc.name == "read_error" {
					return nil, errors.New("failed read")
				}
				if tc.name == "null" {
					return mysqlRows("g", []driver.Value{nil}), nil
				}
				if tc.first == "" {
					return mysqlRows("g"), nil
				}
				return mysqlRows("g", []driver.Value{tc.first}), nil
			}})
			l := newTiDBLimiter(p.Spec.TiDBScan, time.Second, nil)
			var preview *TiDBPreview
			if tc.name != "runtime" {
				preview = &TiDBPreview{}
			}
			pos, err := p.nextGroup(ctx, c, l, nil, preview, nil)
			if (err != nil) != tc.bad || l.stats.Requests != tc.requests || tc.bad && pos != nil {
				t.Fatal(pos, l.stats, err)
			}
			if !tc.bad && (pos == nil || pos.fields[0].String != tc.want || pos.lastPreview != (tc.name == "only") || l.stats.Groups != 1) {
				t.Fatal(pos, l.stats)
			}
		})
	}
}
