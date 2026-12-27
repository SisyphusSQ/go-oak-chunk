package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func dateFixture(t *testing.T) TiDBPlan {
	t.Helper()
	f := newGroupedFixture(t)
	if err := f.preview(); err != nil {
		t.Fatal(err)
	}
	p := f.req.Plan
	p.Spec.TiDBScan.GroupDatePrefix = true
	p.Index, p.Prefix, p.GroupColumns = "PRIMARY", nil, nil
	return p
}

func TestTiDBDateIndexAdmission(t *testing.T) {
	ctx := context.Background()
	if _, err := (TiDBEngine{}).PlanWithPreview(ctx, nil, Spec{}, CountRequest{}, TiDBPreview{AllowDateIndex: true}); !errors.Is(err, ErrPlan) {
		t.Fatal(err)
	}
	base := dateFixture(t)
	var initial string
	for _, fault := range []string{"normal", "unique", "opt_out", "mixed", "short", "hidden", "reverse", "generated", "unknown_type", "expression", "duplicate", "missing_part", "other_name", "probe", "probe_error", "changed_id", "changed_suffix", "group_preferred"} {
		t.Run(fault, func(t *testing.T) {
			p := base
			if !p.Spec.TiDBScan.GroupDatePrefix || p.UsesDateIndex() {
				t.Fatal("invalid base")
			}
			rows := [][]driver.Value{
				{"by_time", int64(7), int64(1), int64(1), "BTREE", "A", "YES", nil, "ts", p.Time.SQLType, p.Time.Collation, int64(p.Time.MaxBytes), "YES", ""},
				{"by_time", int64(7), int64(2), int64(1), "BTREE", "A", "YES", nil, "n", "int", nil, nil, "NO", ""},
			}
			index := "auto"
			switch fault {
			case "unique":
				rows[0][3], rows[1][3] = int64(0), int64(0)
			case "mixed":
				rows[1][3] = int64(0)
			case "short":
				rows[1][7] = int64(2)
			case "hidden":
				rows[1][6] = "NO"
			case "reverse":
				rows[0][5] = "D"
			case "generated":
				rows[1][13] = "STORED GENERATED"
			case "unknown_type":
				rows[1][9] = nil
			case "expression":
				rows[1][8] = nil
			case "duplicate":
				rows[1][8] = "ts"
			case "missing_part":
				rows[1][2] = int64(3)
			case "other_name":
				index = "different"
			case "changed_id":
				rows[0][1], rows[1][1] = int64(8), int64(8)
			case "changed_suffix":
				rows[1][9] = "bigint"
			case "group_preferred":
				rows = append(rows, []driver.Value{"g_date", int64(9), int64(1), int64(1), "BTREE", "A", "YES", nil, "g", "varchar(8)", "utf8mb4_bin", int64(32), "NO", ""},
					[]driver.Value{"g_date", int64(9), int64(2), int64(1), "BTREE", "A", "YES", nil, "ts", p.Time.SQLType, p.Time.Collation, int64(p.Time.MaxBytes), "YES", ""})
			}
			reads := 0
			conn := newScriptConn(t, &mysqlScript{query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
				if q == tidbGroupSQL {
					reads++
					return mysqlRows("index,id,seq,nonunique,type,order,visible,prefix,name,kind,collation,width,nullable,extra", rows...), nil
				}
				if !strings.HasPrefix(q, "SELECT CASE WHEN") {
					t.Fatal(q)
				}
				if fault == "probe_error" {
					return nil, errors.New("unavailable")
				}
				if fault == "probe" {
					return mysqlRows("verified", []driver.Value{nil}), nil
				}
				return mysqlRows("verified", []driver.Value{int64(1)}), nil
			}})
			bound, err := tidbGroupMetadata(ctx, conn, &p, index, fault != "opt_out")
			if (err != nil) != (fault == "probe_error") || reads != 1 {
				t.Fatal(err, reads)
			}
			switch fault {
			case "normal", "unique", "changed_id", "changed_suffix":
				if !bound || !p.UsesDateIndex() || p.Index != "by_time" || len(p.Prefix) != 2 {
					t.Fatal("date-leading index not bound")
				}
				if fault == "normal" {
					initial = p.Shape
				} else if initial == p.Shape {
					t.Fatal("unbound index definition")
				}
			case "group_preferred":
				if !bound || p.UsesDateIndex() || p.Index != "g_date" {
					t.Fatal("group/date preference lost")
				}
			default:
				if bound || p.UsesDateIndex() {
					t.Fatal("unsafe index admitted")
				}
			}
		})
	}
}

func TestTiDBDateIndexBounds(t *testing.T) {
	p := dateFixture(t)
	p.Index = "by_time"
	p.Prefix = []string{"ts", "n"}
	p.GroupColumns = []TiDBGroupColumn{{Column: p.Time, Nullable: true}}
	p.HighKey = [][]byte{[]byte("17")}
	pos := tidbPosition{ordinal: 1, id: []byte("7")}
	pos.fields[1] = sql.NullString{String: "2025-02-01", Valid: true}
	valid := pos.cursor()
	if got, err := p.decodePosition(valid); err != nil || !reflect.DeepEqual(pos, got) {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		part  int
		value string
	}{{0, "row/2"}, {0, "end/1"}, {1, "\x01"}, {2, "\x00"}, {2, "\x012025-02-29"}, {2, "\x012026-01-02"}, {3, "\x01a"}, {4, "\x01"}, {5, "18"}} {
		bad := pos.cursor()
		bad.Key[tc.part] = []byte(tc.value)
		if _, err := p.decodePosition(bad); !errors.Is(err, ErrCursor) {
			t.Fatal(tc, err)
		}
	}
	keys, scope, err := p.lockScope([]Cursor{valid})
	if err != nil || len(keys) != 1 || len(keys[0].Key) != 1 || string(keys[0].Key[0]) != "7" || scope.clause != "" || len(scope.args) != 0 {
		t.Fatal("unexpected lock scope", err)
	}
	q, err := p.groupQuery(pos, 4)
	if err != nil || !strings.Contains(q.stmt, "WHERE `ts` >= ? AND `ts` < ? AND `id` <= ? ORDER BY `ts` LIMIT ?") || !reflect.DeepEqual(q.args, []any{"2025-02-01", "2026-01-02", int64(17), int64(4)}) {
		t.Fatal(q, err)
	}
	for _, fault := range []string{"ordered", "sort", "coarse", "top", "extra", "reversed", "full", "no_limit", "false", "wrong", "multiple", "bad_order"} {
		t.Run(fault, func(t *testing.T) {
			limit, op, access, desc := "Limit_1", "IndexRangeScan_2", "table:"+p.Spec.Target.Table+", index:by_time(ts, n)", "range:"+q.lower+", keep order:true"
			switch fault {
			case "sort":
				limit = "Sort_1"
			case "top":
				limit = "TopN_1"
			case "extra":
				desc = "range:" + q.lower + ", [0,1], keep order:true"
			case "coarse":
				desc = "range:[-inf,+inf], keep order:true"
			case "reversed":
				desc += ", desc"
			case "full":
				op = "IndexFullScan_1"
			case "no_limit":
				limit = "Projection_1"
			case "false":
				desc = strings.ReplaceAll(desc, "true", "false")
			case "wrong":
				access += "other"
			case "multiple":
				desc += ", keep order:true"
			case "bad_order":
				desc += "ish"
			}
			c := newScriptConn(t, &mysqlScript{query: func(sql string, args []driver.NamedValue) (driver.Rows, error) {
				if sql != "EXPLAIN "+q.stmt {
					t.Fatal("unexpected read")
				}
				return mysqlRows("id,access object,operator info", []driver.Value{limit, "", "count:4"}, []driver.Value{op, access, desc}), nil
			}})
			err := q.explain(context.Background(), c, newTiDBLimiter(p.Spec.TiDBScan, time.Second, nil), p)
			if fault == "ordered" && err != nil || fault != "ordered" && !errors.Is(err, errTiDBIndexPlan) {
				t.Fatal(err)
			}
		})
	}
}
