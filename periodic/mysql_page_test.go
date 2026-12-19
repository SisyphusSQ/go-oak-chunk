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

func TestExplainPageEmptyAndStripForceIndex(t *testing.T) {
	t.Run("stripForceIndex", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			in       string
			wantSQL  string
			wantRef  string
			wantOkay bool
		}{
			{
				name:     "single_index",
				in:       "SELECT `id`, `ts` FROM `app`.`events` FORCE INDEX (`idx_ts`) WHERE `ts` < ? LIMIT ?",
				wantSQL:  "SELECT `id`, `ts` FROM `app`.`events` WHERE `ts` < ? LIMIT ?",
				wantRef:  "`app`.`events`",
				wantOkay: true,
			},
			{
				name:     "multi_index_partition",
				in:       "SELECT `ts`, `id` FROM `app`.`events` PARTITION (`p202603`) FORCE INDEX (`idx_ts`, `PRIMARY`) WHERE `ts` < ? LIMIT ?",
				wantSQL:  "SELECT `ts`, `id` FROM `app`.`events` PARTITION (`p202603`) WHERE `ts` < ? LIMIT ?",
				wantRef:  "`app`.`events` PARTITION (`p202603`)",
				wantOkay: true,
			},
			{
				name:     "escaped_backtick_and_paren_in_index",
				in:       "SELECT 1 FROM `a``b`.`t)1` FORCE INDEX (`idx``)1`) WHERE `ts` < ? LIMIT ?",
				wantSQL:  "SELECT 1 FROM `a``b`.`t)1` WHERE `ts` < ? LIMIT ?",
				wantRef:  "`a``b`.`t)1`",
				wantOkay: true,
			},
			{
				name:     "missing_force_index",
				in:       "SELECT 1 FROM `app`.`events` WHERE `ts` < ? LIMIT ?",
				wantOkay: false,
			},
			{
				name:     "non_select",
				in:       "DELETE FROM `app`.`events` FORCE INDEX (`idx_ts`) WHERE `ts` < ? LIMIT ?",
				wantOkay: false,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				gotSQL, gotRef, ok := stripForceIndex(tc.in)
				if ok != tc.wantOkay || gotSQL != tc.wantSQL || gotRef != tc.wantRef {
					t.Fatalf("got (%q, %q, %t), want (%q, %q, %t)", gotSQL, gotRef, ok, tc.wantSQL, tc.wantRef, tc.wantOkay)
				}
			})
		}
	})

	p := pageFixture()
	query, args, err := p.pageSelect(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name            string
		forcedExtra     string
		forcedPossible  string
		unforcedRow     []driver.Value
		probeErr        error
		probeRows       [][]driver.Value
		wantEmpty       bool
		wantErr         error
		wantUnforced    bool
		wantProbeCalled bool
	}{
		{
			name:           "unforced_empty_explain",
			forcedExtra:    "Using where; Using index",
			forcedPossible: p.Index,
			unforcedRow:    []driver.Value{nil, nil, nil, nil, "no matching row in const table"},
			wantEmpty:      true,
			wantUnforced:   true,
		},
		{
			name:            "empty_innodb_table_confirmed_zero_rows",
			forcedExtra:     "Using where; Using index",
			forcedPossible:  p.Index,
			unforcedRow:     []driver.Value{"index", p.Index, p.Index, int64(1), "Using where; Using index"},
			wantEmpty:       true,
			wantUnforced:    true,
			wantProbeCalled: true,
		},
		{
			name:            "non_empty_tiny_table_rejected",
			forcedExtra:     "Using where; Using index",
			forcedPossible:  p.Index,
			unforcedRow:     []driver.Value{"index", p.Index, p.Index, int64(1), "Using where; Using index"},
			probeRows:       [][]driver.Value{{int64(1)}},
			wantErr:         ErrStructure,
			wantUnforced:    true,
			wantProbeCalled: true,
		},
		{
			name:            "probe_error_fails_closed",
			forcedExtra:     "Using where; Using index",
			forcedPossible:  p.Index,
			unforcedRow:     []driver.Value{"index", p.Index, p.Index, int64(1), "Using where; Using index"},
			probeErr:        errors.New("probe failed"),
			wantErr:         ErrStructure,
			wantUnforced:    true,
			wantProbeCalled: true,
		},
		{
			name:           "unforced_index_high_rows_rejected_without_probe",
			forcedExtra:    "Using where; Using index",
			forcedPossible: p.Index,
			unforcedRow:    []driver.Value{"index", p.Index, p.Index, int64(10), "Using where; Using index"},
			wantErr:        ErrStructure,
			wantUnforced:   true,
		},
		{
			name:           "unforced_all_rejected",
			forcedExtra:    "Using where; Using index",
			forcedPossible: p.Index,
			unforcedRow:    []driver.Value{"ALL", nil, p.Index, int64(1), "Using where"},
			wantErr:        ErrStructure,
			wantUnforced:   true,
		},
		{
			name:           "unforced_range_rejected_when_forced_is_index",
			forcedExtra:    "Using where; Using index",
			forcedPossible: p.Index,
			unforcedRow:    []driver.Value{"range", p.Index, p.Index, int64(1), "Using where; Using index"},
			wantErr:        ErrStructure,
			wantUnforced:   true,
		},
		{
			name:           "forced_index_filesort_rejected_without_confirm",
			forcedExtra:    "Using where; Using filesort",
			forcedPossible: p.Index,
			wantErr:        ErrStructure,
		},
		{
			name:           "forced_index_missing_possible_key_rejected_without_confirm",
			forcedExtra:    "Using where; Using index",
			forcedPossible: "",
			wantErr:        ErrStructure,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sawUnforced, sawProbe bool
			conn := newScriptConn(t, &mysqlScript{query: func(q string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.HasPrefix(q, "EXPLAIN ") {
					if strings.Contains(q, "FORCE INDEX") {
						return mysqlRows("type,key,possible_keys,rows,Extra",
							[]driver.Value{"index", p.Index, tc.forcedPossible, int64(1), tc.forcedExtra},
						), nil
					}
					sawUnforced = true
					return mysqlRows("type,key,possible_keys,rows,Extra", tc.unforcedRow), nil
				}
				if strings.HasPrefix(q, "SELECT ") && strings.HasSuffix(q, " FROM `app`.`events` LIMIT 1") {
					sawProbe = true
					if tc.probeErr != nil {
						return nil, tc.probeErr
					}
					return mysqlRows("1", tc.probeRows...), nil
				}
				return nil, errors.New("unexpected query: " + q)
			}})
			empty, err := explainPage(context.Background(), conn, p.Index, query, args)
			if empty != tc.wantEmpty || !errors.Is(err, tc.wantErr) || (tc.wantErr == nil && err != nil) {
				t.Fatalf("got (empty=%t, err=%v), want (empty=%t, err=%v)", empty, err, tc.wantEmpty, tc.wantErr)
			}
			if sawUnforced != tc.wantUnforced || sawProbe != tc.wantProbeCalled {
				t.Fatalf("sawUnforced=%t (want %t), sawProbe=%t (want %t)", sawUnforced, tc.wantUnforced, sawProbe, tc.wantProbeCalled)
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

func TestCompositeMySQLCursorAndBinding(t *testing.T) {
	p := pageFixture()
	p.PK = []Column{{Name: "tenant", SQLType: "int"}, p.Time, {Name: "b", SQLType: "varbinary(16)", MaxBytes: 16}}
	p.Prefix = []string{"TENANT"}
	ts := p.Spec.CutoffUTC.Add(-2*time.Second + 100*time.Microsecond)
	first, err := p.mysqlCandidate([][]byte{[]byte("42"), nil, []byte("a")}, ts)
	if err != nil {
		t.Fatal(err)
	}
	next := copyCursor(first)
	next.Key[2] = []byte("b")
	if !p.pageAdvances(first, next) || p.pageAdvances(next, first) || p.pageAdvances(first, first) {
		t.Fatal("binary order")
	}
	q, args, err := p.pageSelect(&first, 2)
	if err != nil || !strings.HasPrefix(q, "SELECT `ts`, `tenant`, `b` FROM") || !strings.Contains(q, "AND (`ts`, `b`) > (?,?) ORDER BY `ts`, `b` LIMIT ?") || !reflect.DeepEqual(args[len(args)-2], []byte("a")) {
		t.Fatal("resume tuple", q, err)
	}
	in, keys, err := pageKeys(p, []Cursor{first, next})
	if err != nil || in != "(`tenant`,`ts`,`b`) IN ((?,?,?),(?,?,?))" || len(keys) != 6 || keys[1] != p.wall(ts) || keys[0] != int64(42) {
		t.Fatal("tuple binding", in, err)
	}
	if _, _, err := pageKeys(p, make([]Cursor, 13334)); !errors.Is(err, ErrCandidate) {
		t.Fatal("parameter budget")
	}
	for i := range first.Key {
		bad := copyCursor(first)
		bad.Key[i] = nil
		if !errors.Is(validateCursor(p, bad), ErrCursor) {
			t.Fatal("malformed key", i)
		}
	}
	p.Prefix = nil // With no fixed prefix the leading integer determines order.
	next.Key[0] = []byte("41")
	if p.pageAdvances(first, next) {
		t.Fatal("earlier integer wins")
	}
}

func TestCompositeMySQLLockIdentity(t *testing.T) {
	p := pageFixture()
	p.PK = []Column{{Name: "a", SQLType: "varbinary(8)", MaxBytes: 8}, {Name: "b", SQLType: "varbinary(8)", MaxBytes: 8}}
	ts := p.Spec.CutoffUTC.Add(-time.Minute)
	page := []Cursor{{TimeUTC: ts, Key: [][]byte{[]byte("a"), []byte("bc")}}, {TimeUTC: ts, Key: [][]byte{[]byte("ab"), []byte("c")}}}
	for _, tc := range []struct {
		name string
		rows [][]driver.Value
		want error
	}{
		{"framed", [][]driver.Value{{"ab", "c"}, {"a", "bc"}}, nil},
		{"duplicate", [][]driver.Value{{"a", "bc"}, {"a", "bc"}}, ErrStructure},
		{"wrong second column", [][]driver.Value{{"a", "c"}}, ErrStructure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := newScriptConn(t, &mysqlScript{query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
				if !strings.Contains(q, "WHERE (`a`,`b`) IN ((?,?),(?,?)) LIMIT ? FOR UPDATE") || len(a) != 5 {
					t.Fatal("incorrect lock predicate")
				}
				return mysqlRows("a,b", tc.rows...), nil
			}})
			tx, err := conn.BeginTx(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if err = lockPage(context.Background(), tx, p, page); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
}

func TestMySQLFixedPrefixAndEmptyKey(t *testing.T) {
	p := pageFixture()
	p.PK = []Column{{Name: "a", SQLType: "varchar(8)", Collation: "utf8mb4_general_ci", MaxBytes: 32}, {Name: "b", SQLType: "int"}}
	p.Prefix = []string{"A"}
	prev := Cursor{TimeUTC: p.Spec.CutoffUTC.Add(-time.Second), Key: [][]byte{[]byte("FOO"), []byte("2")}}
	next := copyCursor(prev)
	next.Key[0] = []byte("foo")
	for _, v := range []string{"1", "2", "3"} {
		next.Key[1] = []byte(v)
		if p.pageAdvances(prev, next) != (v == "3") {
			t.Errorf("prefix hid suffix order %s", v)
		}
	}
	p.Prefix = nil
	for _, typ := range []string{"varchar(8)", "char(8)", "varbinary(8)"} {
		p.PK[0].SQLType = typ
		empty := copyCursor(prev)
		empty.Key[0] = []byte{}
		if validateCursor(p, empty) != nil || !p.pageAdvances(empty, prev) {
			t.Errorf("valid empty %s rejected", typ)
			continue
		}
		_, args, err := pageKeys(p, []Cursor{empty})
		if err != nil || args[0] == nil || !reflect.DeepEqual(args[0], "") && !reflect.DeepEqual(args[0], []byte{}) {
			t.Errorf("binding %s", typ)
		}
		empty.Key[0] = nil
		if validateCursor(p, empty) == nil {
			t.Error("SQL NULL accepted")
		}
	}
	p.PK = []Column{p.Time}
	if _, _, err := p.pageSelect(nil, 1); !errors.Is(err, ErrCandidate) {
		t.Error("malformed temporal-only PK reached SQL")
	}
}

func TestMySQLDateClockRulesAndCursor(t *testing.T) {
	// 2026-12-11T00:30:00Z is 2026-12-11 08:30:00 +08:00 (same calendar day in UTC and Beijing).
	// 2026-12-11T16:30:00Z is 2026-12-12 00:30:00 +08:00 (next calendar day in Beijing).
	for _, tc := range []struct {
		name     string
		rule     string
		cutoff   time.Time
		wantDate string
		okDay    time.Time
		rejDay   time.Time
	}{
		{"utc_morning", "", time.Date(2026, 12, 11, 0, 30, 0, 0, time.UTC), "2026-12-11", time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)},
		{"beijing_morning", BeijingCalendar, time.Date(2026, 12, 11, 0, 30, 0, 0, time.UTC), "2026-12-11", time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)},
		{"beijing_cross_day", BeijingCalendar, time.Date(2026, 12, 11, 16, 30, 0, 0, time.UTC), "2026-12-12", time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := pageFixture()
			p.Spec.TimeColumn = "created_at"
			p.Spec.Filters = nil
			p.Spec.Target.TimeRule = tc.rule
			p.Spec.CutoffUTC = tc.cutoff
			p.Time = Column{Name: "created_at", SQLType: "date"}
			if !p.dateClock() || !p.validMySQLClockRule() {
				t.Fatalf("expected valid date plan for rule %q", tc.rule)
			}
			pred, args, err := p.mysqlPredicate()
			if err != nil || pred != "`created_at` < ?" || len(args) != 1 || args[0] != tc.wantDate {
				t.Fatalf("predicate=%q args=%v err=%v", pred, args, err)
			}
			okCur := Cursor{TimeUTC: tc.okDay, Key: [][]byte{[]byte("1")}}
			if err := validateCursor(p, okCur); err != nil {
				t.Fatalf("valid cursor rejected: %v", err)
			}
			if got := p.mysqlAfter(okCur); got != tc.okDay.Format(time.DateOnly) {
				t.Fatalf("mysqlAfter=%v", got)
			}
			if err := validateCursor(p, Cursor{TimeUTC: tc.rejDay, Key: [][]byte{[]byte("1")}}); !errors.Is(err, ErrCursor) {
				t.Fatalf("boundary day %s must be rejected, got %v", tc.rejDay, err)
			}
			if err := validateCursor(p, Cursor{TimeUTC: tc.okDay.Add(time.Second), Key: [][]byte{[]byte("1")}}); !errors.Is(err, ErrCursor) {
				t.Fatalf("non-midnight cursor must be rejected, got %v", err)
			}
			// Composite PK containing DATE column.
			p.PK = []Column{{Name: "created_at", SQLType: "date"}, {Name: "id", SQLType: "bigint"}}
			comp, err := p.mysqlCandidate([][]byte{nil, []byte("7")}, []byte(tc.okDay.Format(time.DateOnly)))
			if err != nil || string(comp.Key[0]) != tc.okDay.Format(time.DateOnly) || !comp.TimeUTC.Equal(tc.okDay) {
				t.Fatalf("composite candidate=%+v err=%v", comp, err)
			}
			if err := validateCursor(p, comp); err != nil {
				t.Fatalf("composite cursor rejected: %v", err)
			}
			// Driver time.Time parsing in expected zone vs wrong zone / non-midnight.
			loc := time.UTC
			if tc.rule != "" {
				loc = beijingZone
			}
			parsed, err := p.readClock(time.Date(tc.okDay.Year(), tc.okDay.Month(), tc.okDay.Day(), 0, 0, 0, 0, loc))
			if err != nil || !parsed.Equal(tc.okDay) {
				t.Fatalf("readClock time.Time=%v err=%v", parsed, err)
			}
			if _, err := p.readClock(time.Date(tc.okDay.Year(), tc.okDay.Month(), tc.okDay.Day(), 1, 0, 0, 0, loc)); !errors.Is(err, ErrCandidate) {
				t.Fatalf("non-midnight time.Time accepted: %v", err)
			}
			if _, err := p.readClock([]byte("0000-00-00")); !errors.Is(err, ErrCandidate) {
				t.Fatalf("zero date accepted: %v", err)
			}
		})
	}
	// Reject incompatible rules and redundant time-column filters for DATE.
	for _, badRule := range []string{Beijing, BeijingUTCDatetime, UnixSeconds, UnixMilliseconds} {
		p := pageFixture()
		p.Spec.Target.TimeRule = badRule
		p.Time = Column{Name: "created_at", SQLType: "date"}
		if p.validMySQLClockRule() {
			t.Fatalf("date column must reject rule %q", badRule)
		}
	}
	p := pageFixture()
	p.Spec.TimeColumn = "created_at"
	p.Spec.Target.TimeRule = BeijingCalendar
	p.Time = Column{Name: "created_at", SQLType: "date"}
	p.Spec.Filters = []Filter{{Field: "created_at", Op: "<", ValueType: "string", Values: []string{"2026-12-10T00:00:00Z"}}}
	if p.validMySQLClockRule() {
		t.Fatal("date column must reject redundant time-column filter")
	}
}
