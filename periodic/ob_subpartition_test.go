package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type obSubpartRow struct {
	part, sub, method, expr, subMethod, subExpr string
	partNull, subNull, methodNull, exprNull     bool
	subMethodNull, subExprNull                  bool
}

type obSubLocRow struct {
	part, sub     string
	partNull      bool
	subNull       bool
	tablet, count int64
}

type obSubpartScript struct {
	t            *testing.T
	strategy     Strategy
	zone         string
	timeSQLType  string
	keyIndex     string
	partRows     [][]driver.Value
	subRows      []obSubpartRow
	locRows      []obSubLocRow
	flatLocRows  [][]driver.Value
	localIndexes []string
	explainFn    func(q string) string
	pages        map[string][][][]driver.Value
	counts       map[string]int64
	mu           sync.Mutex
	pageIdx      map[string]int
	selectSQLs   []string
	deleteSQLs   []string
	countSQLs    []string
	subQueryHits int
	subLocHits   int
	flatLocHits  int
}

func (f *obSubpartScript) defaultSubRows() []obSubpartRow {
	return []obSubpartRow{
		{part: "p0", sub: "p0_a", method: "RANGE COLUMNS", expr: "ts", subMethod: "LIST COLUMNS", subExpr: "region"},
		{part: "p0", sub: "p0_b", method: "RANGE COLUMNS", expr: "ts", subMethod: "LIST COLUMNS", subExpr: "region"},
		{part: "p1", sub: "p1_a", method: "RANGE COLUMNS", expr: "ts", subMethod: "LIST COLUMNS", subExpr: "region"},
		{part: "p1", sub: "p1_b", method: "RANGE COLUMNS", expr: "ts", subMethod: "LIST COLUMNS", subExpr: "region"},
	}
}

func (f *obSubpartScript) defaultLocRows() []obSubLocRow {
	return []obSubLocRow{
		{part: "p0", sub: "p0_a", tablet: 200011, count: 1},
		{part: "p0", sub: "p0_b", tablet: 200012, count: 1},
		{part: "p1", sub: "p1_a", tablet: 200013, count: 1},
		{part: "p1", sub: "p1_b", tablet: 200014, count: 1},
	}
}

func (f *obSubpartScript) conn(id int64) *sql.Conn {
	f.t.Helper()
	if f.strategy == "" {
		f.strategy = OBPartition
	}
	if f.zone == "" {
		f.zone = "+00:00"
	}
	if f.timeSQLType == "" {
		f.timeSQLType = "datetime"
	}
	if f.localIndexes == nil {
		f.localIndexes = []string{"ix_ts"}
	}
	if f.pageIdx == nil {
		f.pageIdx = map[string]int{}
	}
	s := &mysqlScript{}
	s.begin = func() error { return nil }
	s.commit = func() error { return nil }
	s.rollback = func() error { return nil }
	s.exec = func(q string, args []driver.NamedValue) (driver.Result, error) {
		f.mu.Lock()
		f.deleteSQLs = append(f.deleteSQLs, q)
		f.mu.Unlock()
		return driver.RowsAffected(1), nil
	}
	s.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
		row := func(v ...driver.Value) (driver.Rows, error) {
			return mysqlRows(strings.Repeat("x,", len(v)-1)+"x", v), nil
		}
		switch {
		case strings.HasPrefix(q, "SHOW VARIABLES"):
			return row("ob_compatibility_mode", "MYSQL")
		case q == obRouteSQL:
			return row(id, 1, nil)
		case q == obIdentitySQL:
			return row("5.7.25-OceanBase_CE-v4.3.5.2", int64(1002), "test@%", "app", id, int64(1), "")
		case q == obTenantSQL:
			return row(1)
		case q == obLimitsSQL:
			return row(f.zone, int64(3000000), int64(3000000), int64(3000000), int64(1000000), int64(1))
		case q == obTableIDSQL:
			return row(int64(500041))
		case q == "SELECT CURRENT_USER()":
			return row("test@%")
		case q == obPlanSafetyQuery:
			return row(1, 1, 0, 0)
		case q == obColumnsSQL:
			pri := "PRI"
			if f.keyIndex != "" {
				pri = ""
			}
			return mysqlRows("name,type,key,null,extra,collation,bytes,precision",
				[]driver.Value{"id", "bigint", pri, "NO", "", "", 0, 0},
				[]driver.Value{"ts", f.timeSQLType, pri, "NO", "", "", 0, 0},
				[]driver.Value{"region", "int", "", "NO", "", "", 0, 0},
			), nil
		case q == obPrimarySQL:
			return mysqlRows("seq,col,prefix,direction",
				[]driver.Value{1, "id", nil, "A"},
				[]driver.Value{2, "ts", nil, "A"},
			), nil
		case q == obUniqueKeySQL:
			return mysqlRows("seq,col,prefix,direction,non_unique,index_type,is_visible,comment",
				[]driver.Value{1, "id", nil, "A", 0, "BTREE", "YES", "VALID"},
				[]driver.Value{2, "ts", nil, "A", 0, "BTREE", "YES", "VALID"},
			), nil
		case q == obLocalIndexSQL:
			data := make([][]driver.Value, 0, len(f.localIndexes))
			for _, idx := range f.localIndexes {
				data = append(data, []driver.Value{idx})
			}
			return mysqlRows("idx", data...), nil
		case q == obIndexIDSQL:
			return mysqlRows("idx,id,count", []driver.Value{"ix_ts", int64(500042), int64(1)}), nil
		case q == obIndexColsSQL:
			return mysqlRows("idx,seq,col,good",
				[]driver.Value{"ix_ts", 1, "ts", true},
				[]driver.Value{"ix_ts", 2, "id", true},
			), nil
		case q == obPartitionsSQL:
			if f.partRows != nil {
				return mysqlRows("part,method,expr,sub", f.partRows...), nil
			}
			data := make([][]driver.Value, 0, len(f.subRows))
			for _, r := range f.subRows {
				var sub driver.Value
				if !r.subNull {
					sub = r.sub
				}
				data = append(data, []driver.Value{r.part, r.method, r.expr, sub})
			}
			return mysqlRows("part,method,expr,sub", data...), nil
		case q == obSubpartitionsSQL:
			f.mu.Lock()
			f.subQueryHits++
			f.mu.Unlock()
			data := make([][]driver.Value, 0, len(f.subRows))
			for _, r := range f.subRows {
				val := func(v string, isNull bool) driver.Value {
					if isNull {
						return nil
					}
					return v
				}
				data = append(data, []driver.Value{
					val(r.part, r.partNull),
					val(r.sub, r.subNull),
					val(r.method, r.methodNull),
					val(r.expr, r.exprNull),
					val(r.subMethod, r.subMethodNull),
					val(r.subExpr, r.subExprNull),
				})
			}
			return mysqlRows("part,sub,method,expr,sub_method,sub_expr", data...), nil
		case q == obSubTabletLocsSQL:
			f.mu.Lock()
			f.subLocHits++
			f.mu.Unlock()
			data := make([][]driver.Value, 0, len(f.locRows))
			for _, r := range f.locRows {
				var part, sub driver.Value
				if !r.partNull {
					part = r.part
				}
				if !r.subNull {
					sub = r.sub
				}
				data = append(data, []driver.Value{part, sub, r.tablet, r.count})
			}
			return mysqlRows("part,sub,tablet,count", data...), nil
		case q == obTabletLocsSQL:
			f.mu.Lock()
			f.flatLocHits++
			f.mu.Unlock()
			return mysqlRows("part,id,count", f.flatLocRows...), nil
		case strings.HasPrefix(q, "EXPLAIN "):
			if f.explainFn != nil {
				return mysqlRows("Query Plan", []driver.Value{f.explainFn(q)}), nil
			}
			op := "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n"
			if strings.Contains(q, "COUNT(*)") {
				op += "|0|SCALAR GROUP BY||1|1|\n|1|SUBPLAN SCAN|candidates|1|1|\n|2|TABLE RANGE SCAN|events(ix_ts)|1|1|\n"
			} else {
				op += "|0|TABLE RANGE SCAN|events(ix_ts)|1|1|\n"
			}
			partLabel := "p0sp0"
			if strings.Contains(q, "PARTITION (`p0_b`)") {
				partLabel = "p0sp1"
			} else if strings.Contains(q, "PARTITION (`p1_a`)") {
				partLabel = "p1sp0"
			} else if strings.Contains(q, "PARTITION (`p1_b`)") {
				partLabel = "p1sp1"
			} else if strings.Contains(q, "PARTITION (`p0`)") {
				partLabel = "p0"
			}
			op += fmt.Sprintf("Outputs & filters:\n  access([events.id],[events.ts]), partitions(%s)\n  limit(2), offset(nil), is_index_back=false, is_global_index=false\n", partLabel)
			return mysqlRows("Query Plan", []driver.Value{op}), nil
		case q == "SHOW COUNT(*) WARNINGS":
			return row(0)
		case strings.Contains(q, "COUNT(*)"):
			f.mu.Lock()
			f.countSQLs = append(f.countSQLs, q)
			f.mu.Unlock()
			for name, n := range f.counts {
				if strings.Contains(q, "PARTITION (`"+name+"`)") {
					return row(n)
				}
			}
			return row(int64(0))
		case strings.Contains(q, "LIMIT 0 FOR UPDATE"):
			return mysqlRows("id"), nil
		case strings.Contains(q, "FROM `app`.`events` PARTITION (`"):
			f.mu.Lock()
			defer f.mu.Unlock()
			f.selectSQLs = append(f.selectSQLs, q)
			for name, batches := range f.pages {
				if strings.Contains(q, "PARTITION (`"+name+"`)") {
					idx := f.pageIdx[name]
					if idx >= len(batches) {
						return mysqlRows("ts,id"), nil
					}
					f.pageIdx[name] = idx + 1
					return mysqlRows("ts,id", batches[idx]...), nil
				}
			}
			return mysqlRows("ts,id"), nil
		default:
			return nil, fmt.Errorf("unexpected query: %s", q)
		}
	}
	return newScriptConn(f.t, s)
}

func obSubpartSpec(strategy Strategy, keyIndex string) Spec {
	return Spec{
		Strategy: strategy,
		Target: Target{
			Resource:      "ob-test-pin",
			ServerUUID:    "ob-tenant:bound-target:1002",
			Schema:        "app",
			Table:         "events",
			TableID:       "500041",
			AccountDigest: fmt.Sprintf("%x", sha256.Sum256([]byte("test@%"))),
		},
		TimeColumn: "ts",
		KeyIndex:   keyIndex,
		CutoffUTC:  time.Date(2026, 1, 20, 0, 0, 0, 0, time.UTC),
	}
}

func TestOBOneLevelPartitionDigestUnchanged(t *testing.T) {
	f := &obSubpartScript{
		t:           t,
		partRows:    [][]driver.Value{{"p0", "RANGE COLUMNS", "ts", nil}},
		flatLocRows: [][]driver.Value{{"p0", int64(200001), int64(1)}},
		counts:      map[string]int64{"p0": 1},
	}
	conn := f.conn(10)
	defer conn.Close()

	spec := obSubpartSpec(OBPartition, "")
	plan, err := (OBEngine{}).Plan(context.Background(), conn, spec, CountRequest{Cap: 100, Timeout: time.Second})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if plan.Subpartitioned {
		t.Fatalf("expected Subpartitioned=false for one-level table")
	}
	if f.subQueryHits != 0 || f.subLocHits != 0 || f.flatLocHits != 1 {
		t.Fatalf("expected one-level queries only: sub=%d subLoc=%d flatLoc=%d", f.subQueryHits, f.subLocHits, f.flatLocHits)
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(raw), "Subpartitioned") {
		t.Fatalf("expected Subpartitioned omitted from JSON when false: %s", raw)
	}
	cols := map[string]planColumn{
		"id":     {Column: Column{Name: "id", SQLType: "bigint"}, Nullable: "NO"},
		"ts":     {Column: Column{Name: "ts", SQLType: "datetime"}, Nullable: "NO"},
		"region": {Column: Column{Name: "region", SQLType: "int"}, Nullable: "NO"},
	}
	wantShape, err := planHash(spec.Target.TableID, cols, plan.PK, plan.Index, plan.IndexID, plan.Prefix, plan.Partitions, plan.Tablets, "RANGE COLUMNS\x00ts")
	if err != nil {
		t.Fatalf("planHash shape: %v", err)
	}
	wantDigest, err := planHash(plan.Version, spec, wantShape)
	if err != nil {
		t.Fatalf("planHash digest: %v", err)
	}
	if plan.Shape != wantShape || plan.Digest != wantDigest {
		t.Fatalf("one-level plan hash drifted: got (%s,%s) want (%s,%s)", plan.Shape, plan.Digest, wantShape, wantDigest)
	}
}

func TestOBSubpartitionPlanRunAndResume(t *testing.T) {
	f := &obSubpartScript{t: t}
	f.subRows = f.defaultSubRows()
	f.locRows = f.defaultLocRows()
	f.counts = map[string]int64{"p0_a": 2, "p0_b": 1, "p1_a": 0, "p1_b": 1}
	f.pages = map[string][][][]driver.Value{
		"p0_a": {
			{{"2026-01-05 00:00:00", int64(1)}},
			{{"2026-01-06 00:00:00", int64(2)}},
		},
		"p0_b": {
			{{"2026-01-07 00:00:00", int64(3)}},
		},
		"p1_b": {
			{{"2026-01-08 00:00:00", int64(4)}},
		},
	}

	planConn := f.conn(10)
	defer planConn.Close()
	spec := obSubpartSpec(OBPartition, "")
	plan, err := (OBEngine{}).Plan(context.Background(), planConn, spec, CountRequest{Cap: 100, Timeout: time.Second})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	wantParts := []string{"p0_a", "p0_b", "p1_a", "p1_b"}
	if !plan.Subpartitioned || !slices.Equal(plan.Partitions, wantParts) || plan.Count.Rows != 4 || plan.Count.State != "exact" {
		t.Fatalf("unexpected plan: sub=%v parts=%v count=%+v", plan.Subpartitioned, plan.Partitions, plan.Count)
	}
	if plan.Tablets["p0_a"] != 200011 || plan.Tablets["p1_b"] != 200014 {
		t.Fatalf("unexpected tablets: %v", plan.Tablets)
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"Subpartitioned":true`) {
		t.Fatalf("expected Subpartitioned in JSON: %s", raw)
	}
	var roundTrip OBPlan
	if err := json.Unmarshal(raw, &roundTrip); err != nil || !obMatch(roundTrip, plan) {
		t.Fatalf("round-trip mismatch: err=%v sub=%v", err, roundTrip.Subpartitioned)
	}
	// Flipping Subpartitioned must fail obMatch even if everything else matches.
	flipped := plan
	flipped.Subpartitioned = false
	if obMatch(flipped, plan) {
		t.Fatalf("obMatch accepted flipped Subpartitioned flag")
	}

	// Resume from p0_a cursor and finish remaining subpartitions.
	t1 := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)
	resumeCursor := Cursor{
		Version:   plan.Version,
		RunID:     "run-sp",
		Digest:    plan.Digest,
		Partition: "p0_a",
		Number:    1,
		Confirmed: 1,
		TimeUTC:   t1,
		Key:       [][]byte{[]byte("1"), []byte("2026-01-05 00:00:00")},
	}
	f.pages["p0_a"] = f.pages["p0_a"][1:]
	wConn := f.conn(11)
	defer wConn.Close()
	engine := OBEngine{}
	w, err := engine.Acquire(context.Background(), wConn, plan.Spec.Target, "w1")
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	hooks := OBHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(context.Context, Receipt) error { return nil },
	}
	req := OBRequest{
		Binding:    Binding{RunID: "run-sp", TaskID: "t1", UnitID: "u1", Epoch: 1, ApprovedDigest: plan.Digest},
		Plan:       plan,
		Writers:    []Session{w},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 1, RowsPerSec: 100, Statement: time.Second, Receipt: time.Second},
		Resume:     map[string]Cursor{"p0_a": resumeCursor},
		NextNumber: 2,
		Confirmed:  1,
	}
	runner, err := engine.NewRun(context.Background(), []*sql.Conn{wConn}, req, hooks)
	if err != nil {
		t.Fatalf("NewRun: %v", err)
	}
	res, err := runner.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.ConfirmedRows != 4 || res.NextNumber != 5 || len(res.Pending) != 0 || res.Frozen {
		t.Fatalf("unexpected result: confirmed=%d next=%d pending=%d frozen=%v", res.ConfirmedRows, res.NextNumber, len(res.Pending), res.Frozen)
	}
	for _, list := range [][]string{f.countSQLs, f.selectSQLs, f.deleteSQLs} {
		if len(list) == 0 {
			t.Fatalf("expected non-empty SQL list")
		}
		for _, q := range list {
			if strings.Contains(q, "SUBPARTITION") {
				t.Fatalf("must not emit SUBPARTITION syntax on OB: %s", q)
			}
			if !strings.Contains(q, "PARTITION (`") {
				t.Fatalf("expected PARTITION (`sp`) syntax: %s", q)
			}
		}
	}
	if len(f.deleteSQLs) != 3 {
		t.Fatalf("expected 3 resumed deletes, got %d: %v", len(f.deleteSQLs), f.deleteSQLs)
	}
	if res.Cursors["p0_a"].Partition != "p0_a" || res.Cursors["p0_b"].Partition != "p0_b" || res.Cursors["p1_b"].Partition != "p1_b" {
		t.Fatalf("unexpected cursors: %+v", res.Cursors)
	}
}

func TestOBSubpartitionParentMappingChangesDigest(t *testing.T) {
	a := &obSubpartScript{t: t}
	a.subRows = a.defaultSubRows()
	a.locRows = a.defaultLocRows()
	ca := a.conn(1)
	defer ca.Close()
	pa, err := (OBEngine{}).Plan(context.Background(), ca, obSubpartSpec(OBPartition, ""), CountRequest{Cap: 10, Timeout: time.Second})
	if err != nil {
		t.Fatalf("plan a: %v", err)
	}

	b := &obSubpartScript{t: t}
	b.subRows = b.defaultSubRows()
	b.subRows[1].part = "p1" // Same subpartition name moved under a different parent.
	b.locRows = b.defaultLocRows()
	b.locRows[1].part = "p1"
	cb := b.conn(2)
	defer cb.Close()
	pb, err := (OBEngine{}).Plan(context.Background(), cb, obSubpartSpec(OBPartition, ""), CountRequest{Cap: 10, Timeout: time.Second})
	if err != nil {
		t.Fatalf("plan b: %v", err)
	}
	if pa.Shape == pb.Shape || pa.Digest == pb.Digest {
		t.Fatalf("moving subpartition to another parent must change Shape and Digest")
	}
}

func TestOBSubpartitionCatalogFailClosed(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*obSubpartScript)
	}{
		{"mixed_null_and_subpart_in_first_query", func(f *obSubpartScript) {
			f.partRows = [][]driver.Value{
				{"p0", "RANGE COLUMNS", "ts", "p0_a"},
				{"p1", "RANGE COLUMNS", "ts", nil},
			}
		}},
		{"mixed_subpart_in_second_query", func(f *obSubpartScript) {
			f.subRows[2].subNull = true
		}},
		{"row_count_drift_between_queries", func(f *obSubpartScript) {
			f.partRows = [][]driver.Value{
				{"p0", "RANGE COLUMNS", "ts", "p0_a"},
				{"p0", "RANGE COLUMNS", "ts", "p0_b"},
			}
		}},
		{"duplicate_subpartition_case_insensitive", func(f *obSubpartScript) {
			f.subRows[2].sub = "P0_A"
			f.locRows[2].sub = "P0_A"
		}},
		{"subpartition_collides_with_parent", func(f *obSubpartScript) {
			f.subRows[1].sub = "p1"
			f.locRows[1].sub = "p1"
		}},
		{"empty_subpartition_method", func(f *obSubpartScript) {
			f.subRows[0].subMethod = ""
		}},
		{"null_subpartition_expr", func(f *obSubpartScript) {
			f.subRows[0].subExprNull = true
		}},
		{"inconsistent_subpartition_method", func(f *obSubpartScript) {
			f.subRows[3].subMethod = "HASH"
		}},
		{"missing_tablet_loc", func(f *obSubpartScript) {
			f.locRows = f.locRows[:3]
		}},
		{"null_subpartition_in_locs", func(f *obSubpartScript) {
			f.locRows[0].subNull = true
		}},
		{"wrong_parent_in_locs", func(f *obSubpartScript) {
			f.locRows[0].part = "p1"
		}},
		{"duplicate_tablet_id", func(f *obSubpartScript) {
			f.locRows[1].tablet = f.locRows[0].tablet
		}},
		{"zero_tablet_id", func(f *obSubpartScript) {
			f.locRows[0].tablet = 0
		}},
		{"multi_tablet_for_subpartition", func(f *obSubpartScript) {
			f.locRows[0].count = 2
		}},
		{"ob_time_rejects_subpartition", func(f *obSubpartScript) {
			f.strategy = OBTime
		}},
		{"non_local_index_rejected", func(f *obSubpartScript) {
			f.localIndexes = []string{}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &obSubpartScript{t: t}
			f.subRows = f.defaultSubRows()
			f.locRows = f.defaultLocRows()
			tc.mutate(f)
			conn := f.conn(10)
			defer conn.Close()
			_, err := (OBEngine{}).Plan(context.Background(), conn, obSubpartSpec(f.strategy, ""), CountRequest{Cap: 10, Timeout: time.Second})
			if !errors.Is(err, ErrStructure) {
				t.Fatalf("expected ErrStructure, got %v", err)
			}
		})
	}
}

func TestOBSubpartitionExplainGates(t *testing.T) {
	p := OBPlan{
		Plan: Plan{
			Spec:  obSubpartSpec(OBPartition, ""),
			Index: "ix_ts",
			PK:    []Column{{Name: "id", SQLType: "bigint"}, {Name: "ts", SQLType: "datetime"}},
			Time:  Column{Name: "ts", SQLType: "datetime"},
		},
		Partitions:     []string{"p0_a"},
		Tablets:        map[string]int64{"p0_a": 200011},
		IndexID:        500042,
		Subpartitioned: true,
	}
	bad := []struct {
		name string
		plan string
	}{
		{"one_level_partition_label", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0) limit(2)"},
		{"multi_subpart_range", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0sp[0-1]) limit(2)"},
		{"multi_subpart_list", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0sp0,p0sp1) limit(2)"},
		{"multi_level1_range", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p[0-1]sp0) limit(2)"},
		{"two_partition_clauses", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0sp0) partitions(p0sp1) limit(2)"},
		{"table_full_scan", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TABLE FULL SCAN|events(ix_ts)|1|1|\npartitions(p0sp0) limit(2)"},
		{"sort_operator", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|SORT||1|1|\n|1|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0sp0) limit(2)"},
		{"topn_sort", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TOP-N SORT||1|1|\n|1|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0sp0) limit(2)"},
		{"temp_table", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TEMP TABLE||1|1|\n|1|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0sp0) limit(2)"},
		{"exchange_out_distr", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|EXCHANGE OUT DISTR||1|1|\n|1|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0sp0) limit(2)"},
		{"px_partition_iterator", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|PX PARTITION ITERATOR||1|1|\n|1|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0sp0) limit(2)"},
		{"global_index", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0sp0) is_global_index=true limit(2)"},
		{"wrong_index", "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TABLE RANGE SCAN|events(other_idx)|1|1|\npartitions(p0sp0) limit(2)"},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			s := &mysqlScript{query: func(string, []driver.NamedValue) (driver.Rows, error) {
				return mysqlRows("Query Plan", []driver.Value{tc.plan}), nil
			}}
			conn := newScriptConn(t, s)
			defer conn.Close()
			if err := obExplain(context.Background(), conn, p, "ts,id FROM app.events LIMIT 2", nil, false); !errors.Is(err, ErrStructure) {
				t.Fatalf("expected ErrStructure for %s, got %v", tc.name, err)
			}
		})
	}

	good := "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n|0|TABLE RANGE SCAN|events(ix_ts)|1|1|\npartitions(p0sp1) limit(2), is_index_back=false, is_global_index=false"
	s := &mysqlScript{query: func(string, []driver.NamedValue) (driver.Rows, error) {
		return mysqlRows("Query Plan", []driver.Value{good}), nil
	}}
	conn := newScriptConn(t, s)
	defer conn.Close()
	if err := obExplain(context.Background(), conn, p, "ts,id FROM app.events LIMIT 2", nil, false); err != nil {
		t.Fatalf("expected valid subpartition EXPLAIN to pass, got %v", err)
	}
}
