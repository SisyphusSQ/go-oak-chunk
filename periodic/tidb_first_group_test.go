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

func TestTiDBFirstGroupRange(t *testing.T) {
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"g", "ts"}
	p.GroupColumns = []TiDBGroupColumn{{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}}, {Column: p.Time}}
	p.highGroup = sql.NullString{String: "z", Valid: true}
	p.firstGroup = sql.NullString{String: "m", Valid: true}
	for _, tc := range []struct {
		name, first, want string
		fail              bool
		n                 int64
	}{
		{"before", "a", "a", false, 2}, {"none", "", "m", false, 2}, {"runtime", "", "m", false, 2},
		{"equal", "m", "", true, 2}, {"greater", "z", "", true, 2}, {"bad", "m ", "", true, 2},
		{"wrong_plan", "a", "a", false, 3}, {"order", "a", "a", false, 3},
		{"read_error", "", "", true, 2}, {"explain_error", "", "", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			c := newScriptConn(t, &mysqlScript{query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
				head := strings.Contains(q, "AND `g` < ?")
				if len(a) != 2 || a[0].Value != "" || head && a[1].Value != "m" || !head && (tc.n != 3 || a[1].Value != "z") || strings.Contains(q, "'m'") {
					return nil, errors.New("unexpected range or binding")
				}
				if strings.HasPrefix(q, "EXPLAIN ") {
					r, order := "[\"\",\"m\")", "true"
					if !head {
						r = "[\"\",\"z\"), (\"z\",+inf]"
					} else {
						switch tc.name {
						case "wrong_plan":
							r += ", [0,1]"
						case "order":
							order = "false"
						case "explain_error":
							return nil, errors.New("explain failed")
						}
					}
					access := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
					return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", access, "range:" + r + ", keep order:" + order}), nil
				}
				if tc.name == "read_error" {
					return nil, errors.New("failed read")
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
			if (err != nil) != tc.fail || l.stats.Requests != tc.n || tc.fail && pos != nil {
				t.Fatal("unexpected result", err, l.stats)
			}
			if !tc.fail && (pos == nil || pos.fields[0].String != tc.want || pos.lastPreview || l.stats.Groups != 1) {
				t.Fatal("missed the successor or earlier group", l.stats)
			}
		})
	}
}
