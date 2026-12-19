package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPlanFilterBinding(t *testing.T) {
	filters := []Filter{
		{"tenant", "=", "integer", []string{"-42"}},
		{"tag", "IN", "string", []string{"a' OR 1=1", ""}},
		{"day", "<", "string", []string{"2026-12-01T01:00:00Z"}},
		{"code", "!=", "integer", []string{"18446744073709551615"}},
		{"done", "IS NULL", "", nil},
	}
	clause, args, err := filterSQL(filters, "day")
	want := " AND `tenant` = ? AND `tag` IN (?,?) AND `day` < ? AND `code` != ? AND `done` IS NULL"
	if err != nil || clause != want || !reflect.DeepEqual(args, []any{int64(-42), "a' OR 1=1", "", "2026-12-01 01:00:00", uint64(math.MaxUint64)}) {
		t.Fatalf("%s %v %v", clause, args, err)
	}
	for _, f := range []Filter{
		{"bad.name", "=", "string", []string{"a"}},
		{"x", "= 1 OR", "integer", []string{"0"}},
		{"x", "=", "integer", []string{"18446744073709551616"}},
		{"x", "=", "integer", []string{"+1"}},
		{"x", "=", "string", nil},
		{"x", "IS NOT NULL", "string", []string{""}},
		{"x", "=", "string", []string{strings.Repeat("x", 257)}},
		{"x", "IN", "string", make([]string, 101)},
		{"x", "IN", "string", nil},
		{"DAY", "IN", "string", []string{"2026-12-01T00:00:00Z"}},
		{"day", "<", "string", []string{"2026-01-01"}},
		{"day", ">", "string", []string{"2026-01-01T00:00:00Z"}},
	} {
		if _, _, err := filterSQL([]Filter{f}, "day"); !errors.Is(err, ErrPlan) {
			t.Errorf("accepted %+v", f)
		}
	}
	if _, _, err := filterSQL(make([]Filter, 11), "day"); !errors.Is(err, ErrPlan) {
		t.Error("accepted 11 filters")
	}
}

func TestPlanIntegerWidthsAndPK(t *testing.T) {
	for _, tc := range []struct {
		typ, value string
		ok         bool
	}{
		{"tinyint", "128", false}, {"smallint(6) unsigned", "65535", true}, {"mediumint", "-8388609", false},
		{"int unsigned", "-1", false}, {"bigint unsigned", "18446744073709551615", true}, {"bigint", "9223372036854775808", false},
		{"varchar(8)", "1", false},
	} {
		if validFilterColumn(Filter{"a", "IN", "integer", []string{tc.value}}, Column{SQLType: tc.typ}, "ts") != tc.ok {
			t.Errorf("wrong width/signedness %+v", tc)
		}
	}
	for _, tc := range []struct {
		typ, collation string
		n              int
		ok             bool
	}{
		{"varchar(128)", "utf8mb4_bin", 512, true}, {"binary(4)", "", 4, true}, {"char(255)", "utf8mb4_bin", 1020, false},
		{"char(8)", "latin1_swedish_ci", 8, false}, {"decimal(8,0)", "", 8, false},
	} {
		if planPK(planColumn{Column: Column{SQLType: tc.typ, Collation: tc.collation, MaxBytes: tc.n}, Nullable: "NO"}) != tc.ok {
			t.Errorf("unexpected PK %+v", tc)
		}
	}
}

func planTestSpec() Spec {
	return Spec{
		Target:   Target{Resource: "resource", ServerUUID: "uuid", Schema: "app", Table: "events"},
		Strategy: MySQLTime, TimeColumn: "ts", CutoffUTC: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Filters: []Filter{{"tenant", "=", "integer", []string{"7"}}},
	}
}

func TestPlanIndexOrder(t *testing.T) {
	s := planTestSpec()
	idx := map[string][]string{"a": {"ts"}, "z": {"tenant", "ts", "pk"}, "b": {"tenant", "ts"}, "aa": {"tenant", "ts", "other", "pk"}}
	best, prefix := choosePlanIndex(s, idx, []string{"pk"})
	if best != "b" || !reflect.DeepEqual(prefix, []string{"tenant"}) {
		t.Fatal(best, prefix)
	}
	for _, f := range []Filter{{"tenant", "IN", "integer", []string{"7"}}, {"tenant", "=", "string", []string{""}}} {
		s.Filters = []Filter{f}
		if got, _ := choosePlanIndex(s, idx, []string{"pk"}); got != "a" {
			t.Fatal("non-equality prefix admitted", got)
		}
	}
	if got, _ := choosePlanIndex(s, map[string][]string{"bad": {"ts", "other"}}, []string{"pk"}); got != "" {
		t.Fatal("unordered suffix")
	}
}

type planFixture struct {
	scenario string
	count    int64
	counted  bool
}

func (f *planFixture) script(t *testing.T) *mysqlScript {
	return &mysqlScript{query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
		version := "8.0.36"
		if f.scenario == "legacy" || f.scenario == "warnings" {
			version = "5.7.40"
		} else if f.scenario == "mysql56" || f.scenario == "warnings56" {
			version = "5.6.51-log"
		}
		switch {
		case q == sessionIdentitySQL:
			return mysqlRows("uuid,user,db,id,zone,version,autocommit", []driver.Value{"uuid", "user@host", "app", int64(1), "+00:00", version, int64(1)}), nil
		case strings.HasPrefix(q, "SELECT TABLE_ID FROM"):
			return mysqlRows("id", []driver.Value{int64(77)}), nil
		case strings.HasPrefix(q, "SELECT VERSION()"):
			return mysqlRows("version,user,fk", []driver.Value{version, "user@host", int64(1)}), nil
		case q == "SELECT @@global.partial_revokes":
			if strings.HasPrefix(version, "5.") {
				t.Fatal("MySQL 5.x queried 8.0 variable")
			}
			return mysqlRows("partial", []driver.Value{map[string]int64{"partial": 1}[f.scenario]}), nil
		case q == "SHOW COUNT(*) WARNINGS":
			return mysqlRows("warnings", []driver.Value{map[string]int64{"warnings": 1, "warnings56": 1}[f.scenario]}), nil
		case q == planSafetyQuery:
			if len(a) != 9 || a[0].Value != "'user'@'host'" || a[7].Value != "events" || a[8].Value != "app" {
				t.Fatalf("bad catalog args %v", a)
			}
			v := []driver.Value{int64(1), int64(1), int64(0), int64(0)}
			switch f.scenario {
			case "grant":
				v[0] = int64(0)
			case "hidden":
				v[1] = int64(0)
			case "trigger":
				v[2] = int64(1)
			case "fk":
				v[3] = int64(1)
			}
			return mysqlRows("global,access,trigger,fk", v), nil
		case strings.HasPrefix(q, planColumnsQuery):
			if !strings.Contains(q, "WHERE TABLE_SCHEMA=? AND TABLE_NAME=? LIMIT 18446744073709551615") || !strings.Contains(q, "c.TABLE_SCHEMA=? AND c.TABLE_NAME=?") ||
				len(a) < 5 || a[0].Value != "app" || a[1].Value != "events" || a[2].Value != "app" || a[3].Value != "events" || a[4].Value != "ts" {
				t.Errorf("both metadata tables must be scoped to the target: %v", a)
			}
			data := [][]driver.Value{{"BASE TABLE", "InnoDB", "id", "bigint unsigned", "", int64(0), nil, "NO", ""}, {"BASE TABLE", "InnoDB", "ts", "datetime(6)", "", int64(0), int64(6), "NO", "DEFAULT_GENERATED"}, {"BASE TABLE", "InnoDB", "tenant", "int unsigned", "", int64(0), nil, "NO", ""}}
			switch f.scenario {
			case "text":
				data[0][3], data[0][4], data[0][5] = "varchar(36)", "utf8mb4_bin", int64(144)
			case "engine":
				data[0][1] = "MyISAM"
			case "precision":
				data[1][6] = int64(7)
			case "generated":
				data[1][8] = "VIRTUAL GENERATED"
			case "missing":
				data = data[:2]
			case "filter_type":
				data[2][3] = "varchar(8)"
			case "drift":
				data[2][3] = "bigint unsigned"
			}
			return mysqlRows("kind,engine,name,type,collation,bytes,precision,nullable,extra", data...), nil
		case q == planIndexesQuery:
			data := [][]driver.Value{{"PRIMARY", int64(1), "id", "BTREE", nil, "A", "YES"}, {"idx", int64(1), "tenant", "BTREE", nil, "A", "YES"}, {"idx", int64(2), "ts", "BTREE", nil, "A", "YES"}}
			names := "index,seq,col,kind,sub,dir,visible"
			switch f.scenario {
			case "legacy", "mysql56", "missing_visibility":
				names = "index,seq,col,kind,sub,dir"
				for i := range data {
					data[i] = data[i][:6]
				}
			case "too_many_keys":
				for i := int64(2); i <= 9; i++ {
					data = append(data, []driver.Value{"PRIMARY", i, "tenant", "BTREE", nil, "A", "YES"})
				}
			case "primary_prefix":
				data[0][4] = int64(1)
			case "composite":
				data = append(data, []driver.Value{"PRIMARY", int64(2), "tenant", "BTREE", nil, "A", "YES"})
			case "invisible":
				data[2][6] = "NO"
			case "desc":
				data[2][5] = "D"
			case "prefix":
				data[1][4] = int64(1)
			case "no_time":
				data = data[:1]
			}
			return mysqlRows(names, data...), nil
		case strings.HasPrefix(q, "EXPLAIN "):
			extra := "Using where"
			if f.scenario == "filesort" {
				extra = "Using filesort"
			}
			return mysqlRows("type,key,Extra", []driver.Value{"range", "idx", extra}), nil
		case strings.HasPrefix(q, "SELECT /*+ MAX_EXECUTION_TIME("):
			f.counted = true
			if !strings.Contains(q, "COUNT(*) FROM (SELECT 1 FROM `app`.`events` FORCE INDEX (`idx`) WHERE `ts` < ? AND `tenant` = ? LIMIT ?)") || len(a) != 3 || a[0].Value != "2026-01-01 00:00:00" || a[2].Value != int64(11) {
				t.Fatalf("unbounded count %s %v", q, a)
			}
			if f.scenario == "timeout" {
				return nil, context.DeadlineExceeded
			}
			return mysqlRows("n", []driver.Value{f.count}), nil
		}
		t.Fatalf("unexpected SQL %s", q)
		return nil, nil
	}}
}

func TestPlanBoundedDigest(t *testing.T) {
	var base Plan
	for _, tc := range []struct {
		name  string
		count int64
		state string
	}{{"cap", 10, "exact"}, {"cap_plus_one", 11, "at_least"}, {"legacy", 0, "exact"}, {"mysql56", 0, "exact"}, {"drift", 8, "exact"}, {"timeout", 0, "unavailable"}, {"invalid", 12, "unavailable"}, {"filesort", 0, "unavailable"}} {
		t.Run(tc.name, func(t *testing.T) {
			f := planFixture{scenario: tc.name, count: tc.count}
			spec := planTestSpec()
			p, err := (MySQLEngine{}).Plan(context.Background(), newScriptConn(t, f.script(t)), spec, CountRequest{Cap: 10, Timeout: time.Second})
			if p.Count.State != tc.state || f.counted == (tc.name == "filesort") {
				t.Fatalf("state=%s counted=%v err=%v", p.Count.State, f.counted, err)
			}
			if tc.state == "unavailable" {
				if !errors.Is(err, ErrCount) || p.Digest != "" {
					t.Fatal("failed count authorized", err)
				}
				return
			}
			if err != nil || p.Count.Rows != tc.count || p.Index != "idx" || p.Spec.Target.TableID != "77" || p.Digest == "" || p.Count.At.IsZero() {
				t.Fatalf("plan invalid %+v %v", p, err)
			}
			spec.Filters[0].Values[0] = "8"
			if p.Spec.Filters[0].Values[0] != "7" {
				t.Fatal("plan aliases caller")
			}
			if tc.name == "cap" {
				base = p
			} else if tc.name == "drift" {
				if p.Shape == base.Shape || p.Digest == base.Digest {
					t.Fatal("filter shape drift hidden")
				}
			} else if p.Digest != base.Digest {
				t.Fatal("count or sample changed digest")
			}
		})
	}
}

func TestPlanRejectsUnverifiedStructure(t *testing.T) {
	for _, name := range []string{"partial", "warnings", "warnings56", "grant", "hidden", "trigger", "fk", "engine", "precision", "generated", "missing", "filter_type", "too_many_keys", "primary_prefix", "invisible", "missing_visibility", "desc", "prefix", "no_time"} {
		t.Run(name, func(t *testing.T) {
			f := planFixture{scenario: name}
			p, err := (MySQLEngine{}).Plan(context.Background(), newScriptConn(t, f.script(t)), planTestSpec(), CountRequest{Cap: 10, Timeout: time.Second})
			if !errors.Is(err, ErrStructure) || f.counted || p.Digest != "" {
				t.Fatalf("unexpected admission %+v %v", p, err)
			}
		})
	}
}

func TestMySQLPlanKeyCompatibility(t *testing.T) {
	for _, scenario := range []string{"integer", "text", "composite"} {
		f := planFixture{scenario: scenario}
		conn := newScriptConn(t, f.script(t))
		p, err := (MySQLEngine{}).Plan(context.Background(), conn, planTestSpec(), CountRequest{Cap: 10, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		columns, err := planColumns(context.Background(), conn, p.Spec)
		if err != nil {
			t.Fatal(err)
		}
		var shapeKey any = "id"
		if scenario == "composite" {
			if len(p.PK) != 2 || p.PK[1].Name != "tenant" {
				t.Fatal("truncated composite")
			}
			shapeKey = p.PK
			spec := p.Spec
			spec.Strategy = MySQLPrimary
			if _, err := primaryInspect(context.Background(), conn, spec); !errors.Is(err, ErrStructure) {
				t.Fatal("id-leading composite PRIMARY accepted")
			}
		}
		want, err := planHash(p.Version, "InnoDB/base/no-delete-trigger/no-mutating-inbound", "77", columns, shapeKey, "idx", []string{"tenant", "ts"})
		digest, hashErr := planHash(p.Version, p.Spec, want)
		if err != nil || hashErr != nil || p.Shape != want || p.Digest != digest {
			t.Fatal("shape/digest mismatch", scenario)
		}
	}
}

func TestMySQLCompositeKeyBounds(t *testing.T) {
	spec := planTestSpec()
	cols := map[string]planColumn{}
	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	for i, name := range keys {
		col := Column{Name: name, SQLType: "int"}
		if i < 4 {
			col.SQLType, col.Collation, col.MaxBytes = "varchar(128)", "utf8mb4_bin", 512
		}
		cols[name] = planColumn{Column: col, Nullable: "NO"}
	}
	if _, err := mysqlPlanKeys(spec, keys, cols); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []planColumn{
		{Column: Column{Name: "e", SQLType: "varbinary(1)", MaxBytes: 1}, Nullable: "NO"},
		{Column: Column{Name: "e", SQLType: "binary(513)", MaxBytes: 513}, Nullable: "NO"},
		{Column: Column{Name: "e", SQLType: "int"}, Nullable: "YES"},
		{Column: Column{Name: "e", SQLType: "decimal"}, Nullable: "NO"},
	} {
		cols["e"] = bad
		if _, err := mysqlPlanKeys(spec, keys, cols); !errors.Is(err, ErrStructure) {
			t.Fatal("invalid PK")
		}
	}
	for _, test := range []struct {
		suffix []string
		ok     bool
	}{
		{nil, true}, {[]string{"B"}, true}, {[]string{"b", "c"}, true}, {[]string{"c"}, false}, {[]string{"b", "other"}, false}, {[]string{"b", "c", "d"}, false},
	} {
		idx := map[string][]string{"test": append([]string{"tenant", "ts"}, test.suffix...)}
		got, _ := choosePlanIndex(spec, idx, []string{"tenant", "b", "c"})
		if (got != "") != test.ok {
			t.Fatal(test.suffix)
		}
	}
}

func TestStoredFilterPlanBinding(t *testing.T) {
	plan := func(extra string, expr driver.Value) (Plan, error) {
		f := &planFixture{count: 1}
		script := f.script(t)
		query := script.query
		script.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
			rows, err := query(q, args)
			if err != nil || !strings.HasPrefix(q, planColumnsQuery) {
				return rows, err
			}
			c := rows.(*scriptedRows)
			c.names = append(c.names, "expression")
			for i := range c.data {
				c.data[i] = append(c.data[i], "")
			}
			c.data[2][8], c.data[2][9] = extra, expr
			return rows, nil
		}
		return (MySQLEngine{}).Plan(context.Background(), newScriptConn(t, script), planTestSpec(), CountRequest{Cap: 10, Timeout: time.Second})
	}
	before, err := plan("STORED GENERATED", "(flag > 0)")
	if err != nil || before.Digest == "" {
		t.Fatal(err)
	}
	after, err := plan("STORED GENERATED", "(flag >= 0)")
	if err != nil || before.Shape == after.Shape || before.Digest == after.Digest {
		t.Fatal("expression drift not detected", err)
	}
	regular, err := plan("", nil)
	if err != nil || before.Digest == regular.Digest {
		t.Fatal("column mode not bound", err)
	}
	old, err := (MySQLEngine{}).Plan(context.Background(), newScriptConn(t, (&planFixture{scenario: "mysql56"}).script(t)), planTestSpec(), CountRequest{Cap: 10, Timeout: time.Second})
	if err != nil || regular.Digest != old.Digest {
		t.Fatal("ordinary plan changed", err)
	}
	for _, tc := range []struct {
		extra string
		expr  driver.Value
	}{
		{"VIRTUAL GENERATED", "(flag > 0)"}, {"STORED GENERATED", nil}, {"STORED GENERATED", " "}, {"STORED GENERATED", []byte{0xff}},
		{"GENERATED", "expr"}, {"", "expr"}, {"STORED GENERATED INVISIBLE", "expr"},
	} {
		if p, e := plan(tc.extra, tc.expr); !errors.Is(e, ErrStructure) || p.Digest != "" {
			t.Error("unverified filter admitted", tc.extra, e)
		}
	}
}

func TestStoredFilterNeverBecomesAKeyOrClock(t *testing.T) {
	spec := planTestSpec()
	c := planColumn{Column: Column{Name: "tenant", SQLType: "int"}, Extra: "STORED GENERATED", Nullable: "NO"}
	expr := []byte("(state = 0)")
	if !c.bindGeneration(spec, expr) {
		t.Fatal("filter refused")
	}
	if _, err := mysqlPlanKeys(spec, []string{"tenant"}, map[string]planColumn{"tenant": c}); !errors.Is(err, ErrStructure) {
		t.Fatal("generated key accepted")
	}
	for _, strategy := range []Strategy{MySQLPrimary, MySQLPartition, OBPartition} {
		other := spec
		other.Strategy = strategy
		if c.bindGeneration(other, expr) {
			t.Error("changed strategy", strategy)
		}
	}
	for _, modify := range []func(*Spec){
		func(s *Spec) { s.TimeColumn = "TENANT" },
		func(s *Spec) { s.KeyIndex = "uk" },
		func(s *Spec) { s.Filters = nil },
	} {
		other := spec
		modify(&other)
		if c.bindGeneration(other, expr) {
			t.Error("accepted column outside stored filter scope")
		}
	}
	c.SQLType = "varchar(8)"
	if c.bindGeneration(spec, expr) {
		t.Error("accepted noninteger generated filter")
	}
}
