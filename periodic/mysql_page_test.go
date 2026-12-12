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

func pageFixture() Plan {
	return Plan{
		Spec: Spec{Target: Target{Schema: "app", Table: "events"}, Strategy: MySQLTime, TimeColumn: "ts", CutoffUTC: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), Filters: []Filter{
			{Field: "tenant", Op: "=", ValueType: "integer", Values: []string{"42"}},
			{Field: "state", Op: "IN", ValueType: "string", Values: []string{"a'", "b"}},
			{Field: "ts", Op: "<", ValueType: "string", Values: []string{"2026-11-30T23:59:59Z"}},
		}},
		Time:  Column{Name: "ts", Precision: 6, SQLType: "datetime(6)"},
		Index: "by_time",
		PK:    []Column{{Name: "id", SQLType: "bigint(20) unsigned"}},
	}
}

func TestPageCursorTypes(t *testing.T) {
	p := pageFixture()
	ts := p.Spec.CutoffUTC.Add(-time.Second)
	for _, tc := range []struct {
		typ, key string
		want     any
	}{
		{"bigint(20) unsigned", "18446744073709551615", uint64(math.MaxUint64)},
		{"bigint(20) unsigned", "18446744073709551616", nil},
		{"bigint(20) unsigned", "-1", nil},
		{"bigint", "-9223372036854775808", int64(math.MinInt64)},
		{"mediumint(8)", "8388608", nil},
		{"int", "001", nil}, {"int", "-0", nil}, {"int", "+5", nil}, {"int", "5.0", nil},
		{"binary(4)", "\x00\xff\x00\x00", []byte{0, 255, 0, 0}},
		{"binary(4)", "abc", nil},
		{"varbinary(4)", "\xff", []byte{255}}, {"varbinary(4)", "abcde", nil},
		{"varchar(1)", "😎", "😎"}, {"varchar(1)", "\xff", nil},
		{"varchar(1)", "", nil}, {"varchar(1)", "ab", nil}, {"decimal", "0", nil},
	} {
		pk := Column{SQLType: tc.typ, MaxBytes: 4, Collation: "utf8mb4_bin"}
		value, err := pageKey(pk, []byte(tc.key))
		if !reflect.DeepEqual(value, tc.want) || (err != nil) != (tc.want == nil) {
			t.Errorf("%s key=%q value=%v err=%v", tc.typ, tc.key, value, err)
		}
	}
	p.Time.Precision = 3
	for _, bad := range []Cursor{
		{TimeUTC: ts.Add(time.Microsecond), Key: [][]byte{[]byte("1")}},
		{TimeUTC: ts.In(time.FixedZone("local", 3600)), Key: [][]byte{[]byte("1")}},
		{TimeUTC: p.Spec.CutoffUTC, Key: [][]byte{[]byte("1")}},
		{TimeUTC: ts},
		{TimeUTC: ts, Key: [][]byte{[]byte("1"), []byte("2")}},
	} {
		if !errors.Is(validateCursor(p, bad), ErrCursor) {
			t.Fatal("accepted invalid cursor")
		}
	}
}

func pageArgs(args []driver.NamedValue) []any {
	values := make([]any, len(args))
	for i, a := range args {
		values[i] = a.Value
	}
	return values
}

func TestPageCollatedTiesAndResume(t *testing.T) {
	ctx := context.Background()
	p := pageFixture()
	p.PK[0] = Column{Name: "id", SQLType: "varchar(40)", MaxBytes: 160, Collation: "utf8mb4_general_ci"}
	ts := p.Spec.CutoffUTC.Add(-2*time.Second + 123456*time.Microsecond)
	keys := [][]string{{"a", "B "}, {"c", "D"}, {"e", "a\x00"}, {}}
	base := "SELECT `id`, `ts` FROM `app`.`events` FORCE INDEX (`by_time`) WHERE `ts` < ? AND `tenant` = ? AND `state` IN (?,?) AND `ts` < ?"
	var after *Cursor
	for i, batch := range keys {
		expected := base
		args := []any{"2026-12-01 00:00:00", int64(42), "a'", "b", "2026-11-30 23:59:59"}
		if i > 0 {
			expected += " AND (`ts` > ? OR (`ts` = ? AND `id` > ?))"
			tval := "2026-11-30 23:59:58.123456"
			if i == 3 {
				tval = "2026-11-30 23:59:58.123457"
			}
			args = append(args, tval, tval, keys[i-1][1])
		}
		expected += " ORDER BY `ts`, `id` LIMIT ?"
		args = append(args, int64(2))
		calls := 0
		conn := newScriptConn(t, &mysqlScript{query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
			calls++
			want := expected
			if calls == 1 {
				want = "EXPLAIN " + expected
			}
			if q != want || !reflect.DeepEqual(pageArgs(a), args) {
				t.Fatalf("page %d: %s %v", i, q, pageArgs(a))
			}
			if calls == 1 {
				return mysqlRows("type,key,Extra", []driver.Value{"range", p.Index, "Using index"}), nil
			}
			var data [][]driver.Value
			for j, k := range batch {
				var stamp any = []byte("2026-11-30 23:59:58.123456")
				if i == 2 && j == 1 {
					stamp = ts.Add(time.Microsecond)
				}
				data = append(data, []driver.Value{[]byte(k), stamp})
			}
			return mysqlRows("id,ts", data...), nil
		}})
		got, err := readPage(ctx, conn, p, after, 2)
		if err != nil || len(got) != len(batch) || calls != 2 {
			t.Fatalf("page %d: %v %v", i, got, err)
		}
		for j, c := range got {
			if string(c.Key[0]) != batch[j] {
				t.Fatal("lossy key")
			}
			after = &got[j]
		}
	}
}

func TestPageRejectsBadPlans(t *testing.T) {
	p := pageFixture()
	for _, tc := range []struct {
		name   string
		values []driver.Value
		empty  bool
	}{
		{"full_scan", []driver.Value{"ALL", nil, ""}, false},
		{"other_index", []driver.Value{"range", "other", ""}, false},
		{"index_scan", []driver.Value{"index", p.Index, ""}, false},
		{"filesort", []driver.Value{"range", p.Index, "Using filesort"}, false},
		{"temporary", []driver.Value{"range", p.Index, "Using temporary"}, false},
		{"empty", []driver.Value{nil, nil, "Impossible WHERE"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := newScriptConn(t, &mysqlScript{query: func(q string, _ []driver.NamedValue) (driver.Rows, error) {
				if !strings.HasPrefix(q, "EXPLAIN ") {
					t.Fatal("unexpected candidate read")
				}
				return mysqlRows("type,key,Extra", tc.values), nil
			}})
			rows, err := readPage(context.Background(), conn, p, nil, 1)
			if len(rows) != 0 || tc.empty && err != nil || !tc.empty && !errors.Is(err, ErrStructure) {
				t.Fatalf("rows=%v err=%v", rows, err)
			}
		})
	}
}

func TestPageRejectsInvalidRows(t *testing.T) {
	p := pageFixture()
	ts := p.Spec.CutoffUTC.Add(-time.Minute)
	after := Cursor{TimeUTC: ts, Key: [][]byte{[]byte("2")}}
	for name, data := range map[string][][]driver.Value{
		"cursor_repeat":  {{"2", ts}},
		"descending":     {{"10", ts}, {"9", ts}},
		"time_reversal":  {{"10", ts.Add(-time.Second)}},
		"duplicate":      {{"10", ts}, {"10", ts.Add(time.Second)}},
		"cutoff":         {{"10", p.Spec.CutoffUTC}},
		"submicrosecond": {{"10", ts.Add(time.Nanosecond)}},
		"invalid_time":   {{"10", "0000-00-00 00:00:00"}},
		"null":           {{nil, ts}},
		"overflow":       {{"18446744073709551616", ts}},
		"excess":         {{"3", ts}, {"4", ts}, {"5", ts}},
	} {
		t.Run(name, func(t *testing.T) {
			conn := newScriptConn(t, &mysqlScript{query: func(q string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.HasPrefix(q, "EXPLAIN ") {
					return mysqlRows("type,key,Extra", []driver.Value{"ref", p.Index, nil}), nil
				}
				return mysqlRows("id,ts", data...), nil
			}})
			rows, err := readPage(context.Background(), conn, p, &after, 2)
			if rows != nil || !errors.Is(err, ErrCandidate) {
				t.Fatalf("rows=%v err=%v", rows, err)
			}
		})
	}
}

func TestPageWindowAndLock(t *testing.T) {
	ctx := context.Background()
	p := pageFixture()
	ts := p.Spec.CutoffUTC.Add(-time.Minute)
	page := []Cursor{{TimeUTC: ts, Key: [][]byte{[]byte("4")}}, {TimeUTC: ts, Key: [][]byte{[]byte("18446744073709551615")}}}
	start := time.Date(2026, 12, 1, 1, 0, 0, 123456123, time.UTC)
	for _, name := range []string{"ordinary", "window", "zero", "out_of_range", "extra_lock", "duplicate_lock"} {
		t.Run(name, func(t *testing.T) {
			w := Window{Unlimited: name == "ordinary", Start: start, End: start.Add(time.Minute)}
			writes := 0
			conn := newScriptConn(t, &mysqlScript{
				query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
					if q == "SELECT `id` FROM `app`.`events` LIMIT 0 FOR UPDATE" {
						return mysqlRows("id"), nil
					}
					if q != "SELECT `id` FROM `app`.`events` FORCE INDEX (`PRIMARY`) WHERE `id` IN (?,?) LIMIT ? FOR UPDATE" || !reflect.DeepEqual(pageArgs(a), []any{uint64(4), uint64(math.MaxUint64), int64(3)}) {
						t.Fatalf("lock: %s %v", q, pageArgs(a))
					}
					data := [][]driver.Value{{"4"}}
					if name == "duplicate_lock" {
						data = append(data, []driver.Value{"4"})
					}
					if name == "extra_lock" {
						data = append(data, []driver.Value{"6"})
					}
					return mysqlRows("id", data...), nil
				},
				exec: func(q string, a []driver.NamedValue) (driver.Result, error) {
					writes++
					want := "DELETE FROM `app`.`events` WHERE `ts` < ? AND `tenant` = ? AND `state` IN (?,?) AND `ts` < ? AND `id` IN (?,?)"
					args := []any{"2026-12-01 00:00:00", int64(42), "a'", "b", "2026-11-30 23:59:59", uint64(4), uint64(math.MaxUint64)}
					if !w.Unlimited {
						want += " AND UTC_TIMESTAMP(6) >= ? AND UTC_TIMESTAMP(6) < ?"
						args = append(args, "2026-12-01 01:00:00.123457", "2026-12-01 01:01:00.123457")
					}
					if q != want+" LIMIT ?" || !reflect.DeepEqual(pageArgs(a), append(args, int64(2))) {
						t.Fatalf("delete: %s %v", q, pageArgs(a))
					}
					switch name {
					case "zero":
						return driver.RowsAffected(0), nil
					case "out_of_range":
						return driver.RowsAffected(3), nil
					default:
						return driver.RowsAffected(1), nil
					}
				},
			})
			tx, err := conn.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if err := pinPage(ctx, tx, p); err != nil {
				t.Fatal(err)
			}
			err = lockPage(ctx, tx, p, page)
			if name == "extra_lock" || name == "duplicate_lock" {
				if !errors.Is(err, ErrStructure) || writes != 0 {
					t.Fatalf("lock err=%v writes=%d", err, writes)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			n, err := deletePage(ctx, tx, p, page, w)
			if writes != 1 {
				t.Fatal("unexpected writes", writes)
			}
			if name == "out_of_range" {
				if !errors.Is(err, ErrWrite) {
					t.Fatal("accepted excess effects")
				}
			} else if err != nil || (name == "zero" && n != 0) || (name != "zero" && n != 1) {
				t.Fatalf("effects=%d err=%v", n, err)
			}
		})
	}
}
