package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

type obTimeColDef struct {
	name      string
	sqlType   string
	key       string
	nullable  string
	extra     string
	collation string
	maxBytes  int
	precision int
}

type obTimeIndexCol struct {
	name string
	seq  int
	col  string
	good bool
}

type obTimeScript struct {
	t           *testing.T
	zone        string
	cols        []obTimeColDef
	pkCols      []string
	indexes     map[string]int64
	indexCols   []obTimeIndexCol
	partitioned bool
	tabletID    int64
	proxyID     int64
	explainOp   string // override leaf operator or plan fault: "full", "sort", "global", "wrong_index", "exchange", "multi_part"
	failCommit  bool
	driftTablet bool
	failRoute   bool // fail post-DELETE route check for proxy
	pages       [][][]driver.Value
	pageCols    string
	pageIdx     int
	mu          sync.Mutex
	selectSQLs  []string
	selectArgs  [][]any
	deleteSQLs  []string
	deleteArgs  [][]any
	inTx        bool
	deleteCalls int
}

func (f *obTimeScript) conn(id int64) *sql.Conn {
	f.t.Helper()
	if f.zone == "" {
		f.zone = "+00:00"
	}
	if f.tabletID == 0 {
		f.tabletID = 9001
	}
	if f.indexes == nil {
		f.indexes = map[string]int64{"ix_ts": 701}
	}
	if f.pageCols == "" {
		f.pageCols = "ts,tenant_id,id"
	}
	s := &mysqlScript{}
	if f.proxyID != 0 {
		s.beginOpts = func(driver.TxOptions) error { return nil }
	}
	s.begin = func() error {
		f.mu.Lock()
		f.inTx = true
		f.mu.Unlock()
		return nil
	}
	s.commit = func() error {
		f.mu.Lock()
		f.inTx = false
		fail := f.failCommit
		f.mu.Unlock()
		if fail {
			return driver.ErrBadConn
		}
		return nil
	}
	s.rollback = func() error {
		f.mu.Lock()
		f.inTx = false
		f.mu.Unlock()
		return nil
	}
	s.exec = func(q string, args []driver.NamedValue) (driver.Result, error) {
		vals := make([]any, len(args))
		for i, a := range args {
			vals[i] = a.Value
		}
		f.mu.Lock()
		f.deleteSQLs = append(f.deleteSQLs, q)
		f.deleteArgs = append(f.deleteArgs, vals)
		f.deleteCalls++
		f.mu.Unlock()
		return driver.RowsAffected(1), nil
	}
	s.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
		row := func(v ...driver.Value) (driver.Rows, error) {
			return mysqlRows(strings.Repeat("x,", len(v)-1)+"x", v), nil
		}
		vals := make([]any, len(args))
		for i, a := range args {
			vals[i] = a.Value
		}
		f.mu.Lock()
		inTx := f.inTx
		tablet := f.tabletID
		if f.driftTablet && f.deleteCalls > 0 {
			tablet++
		}
		delCalls := f.deleteCalls
		f.mu.Unlock()
		switch {
		case strings.HasPrefix(q, "SHOW VARIABLES"):
			return row("ob_compatibility_mode", "MYSQL")
		case q == obRouteSQL:
			proxy := f.proxyID
			if f.failRoute && delCalls > 0 {
				proxy++
			}
			return row(id, 1, proxy)
		case q == obTxStateSQL:
			if inTx {
				return row("READ-COMMITTED", id, int64(888), "ACTIVE")
			}
			return row("READ-COMMITTED", id, int64(0), "")
		case q == obTxMarkerSQL:
			val := "0"
			if inTx {
				val = "1"
			}
			return row("ob_proxy_set_trx_executed", val, "sys var", "0", "&& invisible && session_scope && readonly")
		case q == obIdentitySQL:
			return row("5.7.25-OceanBase_CE-v4.3.5.6", int64(1002), "test@%", "app", id, int64(1), "")
		case q == obTenantSQL:
			return row(1)
		case q == obLimitsSQL:
			return row(f.zone, int64(3000000), int64(3000000), int64(3000000), int64(1000000), int64(1))
		case q == obTableIDSQL:
			return row(int64(42))
		case q == "SELECT CURRENT_USER()":
			return row("test@%")
		case q == obPlanSafetyQuery:
			return row(1, 1, 0, 0)
		case q == obColumnsSQL:
			data := make([][]driver.Value, 0, len(f.cols))
			for _, c := range f.cols {
				data = append(data, []driver.Value{c.name, c.sqlType, c.key, c.nullable, c.extra, c.collation, c.maxBytes, c.precision})
			}
			return mysqlRows("name,type,key,null,extra,collation,bytes,precision", data...), nil
		case q == obPrimarySQL:
			data := make([][]driver.Value, 0, len(f.pkCols))
			for i, col := range f.pkCols {
				data = append(data, []driver.Value{i + 1, col, nil, "A"})
			}
			return mysqlRows("seq,col,prefix,direction", data...), nil
		case q == obPartitionsSQL:
			if f.partitioned {
				return mysqlRows("part,method,expr,sub", []driver.Value{"p0", "RANGE", "ts", nil}), nil
			}
			return mysqlRows("part,method,expr,sub", []driver.Value{nil, nil, nil, nil}), nil
		case q == obSingleTabletSQL:
			return row(tablet)
		case q == obIndexIDSQL:
			data := make([][]driver.Value, 0, len(f.indexes))
			for name, idxID := range f.indexes {
				data = append(data, []driver.Value{name, idxID, int64(1)})
			}
			return mysqlRows("name,idx_id,cnt", data...), nil
		case q == obIndexColsSQL:
			data := make([][]driver.Value, 0, len(f.indexCols))
			for _, ic := range f.indexCols {
				data = append(data, []driver.Value{ic.name, ic.seq, ic.col, ic.good})
			}
			return mysqlRows("index,seq,col,good", data...), nil
		case strings.HasPrefix(q, "EXPLAIN "):
			idxName := "ix_ts"
			for name := range f.indexes {
				if strings.Contains(q, "FORCE INDEX (`"+name+"`)") {
					idxName = name
					break
				}
			}
			op := "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n"
			leafKind := "TABLE RANGE SCAN"
			leafName := "events(" + idxName + ")"
			extra := "  partitions(p0)\n"
			switch f.explainOp {
			case "full":
				leafKind = "TABLE FULL SCAN"
			case "wrong_index":
				leafName = "events(ix_other)"
			case "global":
				extra = "  is_global_index=true\n"
			case "multi_part":
				extra = "  partitions(p0-p1)\n"
			}
			if strings.Contains(q, "COUNT(*)") {
				op += "|0|SCALAR GROUP BY||1|1|\n|1|SUBPLAN SCAN|candidates|1|1|\n|2|LIMIT||1|1|\n"
				op += fmt.Sprintf("|3|%s|%s|1|1|\nOutputs & filters:\n%s", leafKind, leafName, extra)
			} else {
				switch f.explainOp {
				case "sort":
					op += "|0|LIMIT||1|1|\n|1|SORT||1|1|\n|2|TABLE RANGE SCAN|" + leafName + "|1|1|\n"
				case "exchange":
					op += "|0|EXCHANGE IN REMOTE||1|1|\n|1|LIMIT||1|1|\n|2|TABLE RANGE SCAN|" + leafName + "|1|1|\n"
				default:
					op += "|0|LIMIT||1|1|\n"
					op += fmt.Sprintf("|1|%s|%s|1|1|\nOutputs & filters:\n%s", leafKind, leafName, extra)
				}
			}
			return mysqlRows("Query Plan", []driver.Value{op}), nil
		case q == "SHOW COUNT(*) WARNINGS":
			return row(0)
		case strings.Contains(q, "LIMIT 0 FOR UPDATE"):
			return mysqlRows("id"), nil
		case strings.Contains(q, "COUNT(*)"):
			return row(int64(2))
		case strings.Contains(q, "FORCE INDEX"):
			f.mu.Lock()
			f.selectSQLs = append(f.selectSQLs, q)
			f.selectArgs = append(f.selectArgs, vals)
			idx := f.pageIdx
			f.pageIdx++
			var page [][]driver.Value
			if idx < len(f.pages) {
				page = f.pages[idx]
			}
			f.mu.Unlock()
			return mysqlRows(f.pageCols, page...), nil
		default:
			f.t.Errorf("unexpected query: %s", q)
			return nil, errors.New("unexpected")
		}
	}
	return newScriptConn(f.t, s)
}

func obTimeDefaultCols(timeCol, timeSQLType string) []obTimeColDef {
	return []obTimeColDef{
		{name: "tenant_id", sqlType: "varchar(64)", key: "PRI", nullable: "NO", collation: "utf8mb4_bin", maxBytes: 256},
		{name: "id", sqlType: "bigint unsigned", key: "PRI", nullable: "NO"},
		{name: timeCol, sqlType: timeSQLType, key: "", nullable: "NO"},
	}
}

func TestOBTimeCompositePKAllClocks(t *testing.T) {
	ctx := context.Background()
	cutoff := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name     string
		timeCol  string
		sqlType  string
		rule     string
		zone     string
		row1Time any
		row2Time any
	}{
		{
			name: "datetime_utc", timeCol: "ts", sqlType: "datetime", rule: "", zone: "+00:00",
			row1Time: "2026-06-14 01:00:00", row2Time: "2026-06-14 01:00:00",
		},
		{
			name: "timestamp_beijing", timeCol: "ts", sqlType: "timestamp", rule: Beijing, zone: "+08:00",
			row1Time: "2026-06-14 09:00:00", row2Time: "2026-06-14 09:00:00",
		},
		{
			name: "date_beijing_calendar", timeCol: "biz_date", sqlType: "date", rule: BeijingCalendar, zone: "+08:00",
			row1Time: "2026-06-13", row2Time: "2026-06-14",
		},
		{
			name: "unix_seconds", timeCol: "ts", sqlType: "bigint", rule: UnixSeconds, zone: "+08:00",
			row1Time: int64(1781300000), row2Time: int64(1781300001),
		},
		{
			name: "unix_milliseconds", timeCol: "ts", sqlType: "bigint", rule: UnixMilliseconds, zone: "+08:00",
			row1Time: int64(1781300000123), row2Time: int64(1781300000456),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &obTimeScript{
				t:      t,
				zone:   tc.zone,
				cols:   obTimeDefaultCols(tc.timeCol, tc.sqlType),
				pkCols: []string{"tenant_id", "id"},
				indexCols: []obTimeIndexCol{
					{name: "ix_ts", seq: 1, col: tc.timeCol, good: true},
				},
				pages: [][][]driver.Value{
					{{tc.row1Time, []byte("t1"), []byte("10")}},
					{{tc.row2Time, []byte("t1"), []byte("11")}},
					nil,
				},
			}
			conn := f.conn(101)
			spec := Spec{
				Target: Target{
					Resource:   "ob-cluster-1",
					ServerUUID: "ob-tenant:bound-target:1002",
					Schema:     "app",
					Table:      "events",
					TimeRule:   tc.rule,
				},
				Strategy:   OBTime,
				TimeColumn: tc.timeCol,
				CutoffUTC:  cutoff,
			}
			var eng OBEngine
			plan, err := eng.Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 2 * time.Second})
			if err != nil {
				t.Fatalf("Plan failed: %v", err)
			}
			if plan.Version != string(OBTime) || plan.Index != "ix_ts" || plan.IndexID != 701 || plan.Tablets[""] != 9001 || len(plan.PK) != 2 {
				t.Fatalf("unexpected plan: %+v", plan)
			}
			sess, err := eng.Acquire(ctx, conn, plan.Spec.Target, "w1")
			if err != nil {
				t.Fatalf("Acquire failed: %v", err)
			}
			var receipts []Receipt
			runner, err := eng.NewRun(ctx, []*sql.Conn{conn}, OBRequest{
				Binding:    Binding{TaskID: "1", RunID: "10", UnitID: "u1", ApprovedDigest: plan.Digest, Epoch: 1},
				Plan:       plan,
				Writers:    []Session{sess},
				Window:     Window{Unlimited: true},
				Remaining:  Limits{BatchSize: 1, RowsPerSec: 100, Statement: 2 * time.Second, Receipt: 2 * time.Second},
				NextNumber: 1,
			}, OBHooks{
				BeforeBatch: func(context.Context, Batch) error { return nil },
				BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
					return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
				},
				AfterCommit: func(_ context.Context, r Receipt) error {
					receipts = append(receipts, r)
					return nil
				},
			})
			if err != nil {
				t.Fatalf("NewRun failed: %v", err)
			}
			res, err := runner.Run(ctx)
			if err != nil {
				t.Fatalf("Run failed: %v", err)
			}
			if res.Reason != oak.ControlledExhausted || res.ConfirmedRows != 2 || len(receipts) != 2 {
				t.Fatalf("unexpected result: %+v receipts=%d", res, len(receipts))
			}
			if len(f.selectSQLs) < 2 || !strings.Contains(f.selectSQLs[1], "(`"+tc.timeCol+"`,`tenant_id`,`id`) > (?,?,?)") {
				t.Fatalf("expected composite tuple continuation SQL, got: %v", f.selectSQLs)
			}
			if len(f.deleteSQLs) != 2 || !strings.Contains(f.deleteSQLs[0], "(`tenant_id`,`id`) IN ((?,?))") || !strings.Contains(f.deleteSQLs[0], "LIMIT ?") {
				t.Fatalf("expected composite PK DELETE with LIMIT, got: %v", f.deleteSQLs)
			}
			if strings.Contains(f.deleteSQLs[0], "PARTITION (") {
				t.Fatalf("unexpected PARTITION clause in OBTime DELETE: %s", f.deleteSQLs[0])
			}
			cur := res.Cursors[""]
			if cur.Version != string(OBTime) || cur.Partition != "" || len(cur.Key) != 2 || string(cur.Key[0]) != "t1" || string(cur.Key[1]) != "11" {
				t.Fatalf("unexpected final cursor: %+v", cur)
			}
		})
	}
}

func TestOBTimeEqualityPrefixAndResume(t *testing.T) {
	ctx := context.Background()
	cutoff := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	f := &obTimeScript{
		t:       t,
		zone:    "+00:00",
		cols:    obTimeDefaultCols("ts", "datetime"),
		pkCols:  []string{"tenant_id", "id"},
		indexes: map[string]int64{"ix_tenant_ts": 702},
		indexCols: []obTimeIndexCol{
			{name: "ix_tenant_ts", seq: 1, col: "tenant_id", good: true},
			{name: "ix_tenant_ts", seq: 2, col: "ts", good: true},
		},
		pages: [][][]driver.Value{
			{{"2026-06-14 02:00:00", []byte("t1"), []byte("20")}},
			nil,
		},
	}
	conn := f.conn(102)
	spec := Spec{
		Target: Target{
			Resource:   "ob-cluster-1",
			ServerUUID: "ob-tenant:bound-target:1002",
			Schema:     "app",
			Table:      "events",
		},
		Strategy:   OBTime,
		TimeColumn: "ts",
		CutoffUTC:  cutoff,
		Filters:    []Filter{{Field: "tenant_id", Op: "=", ValueType: "string", Values: []string{"t1"}}},
	}
	var eng OBEngine
	plan, err := eng.Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("Plan failed: %v", err)
	}
	if plan.Index != "ix_tenant_ts" || len(plan.Prefix) != 1 || plan.Prefix[0] != "tenant_id" {
		t.Fatalf("expected prefix [tenant_id], got index=%s prefix=%v", plan.Index, plan.Prefix)
	}
	sess, err := eng.Acquire(ctx, conn, plan.Spec.Target, "w1")
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	resumeCur := Cursor{
		Version:   plan.Version,
		RunID:     "10",
		Digest:    plan.Digest,
		Partition: "",
		Number:    1,
		Confirmed: 1,
		TimeUTC:   time.Date(2026, 6, 14, 1, 0, 0, 0, time.UTC),
		Key:       [][]byte{[]byte("t1"), []byte("10")},
	}
	runner, err := eng.NewRun(ctx, []*sql.Conn{conn}, OBRequest{
		Binding:    Binding{TaskID: "1", RunID: "10", UnitID: "u1", ApprovedDigest: plan.Digest, Epoch: 1},
		Plan:       plan,
		Writers:    []Session{sess},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 10, RowsPerSec: 100, Statement: 2 * time.Second, Receipt: 2 * time.Second},
		Resume:     map[string]Cursor{"": resumeCur},
		NextNumber: 2,
		Confirmed:  1,
	}, OBHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(context.Context, Receipt) error { return nil },
	})
	if err != nil {
		t.Fatalf("NewRun failed: %v", err)
	}
	res, err := runner.Run(ctx)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if res.ConfirmedRows != 2 || res.NextNumber != 3 {
		t.Fatalf("unexpected resume result: %+v", res)
	}
	if len(f.selectSQLs) == 0 || !strings.Contains(f.selectSQLs[0], "(`ts`,`id`) > (?,?) ORDER BY `ts`,`id`") {
		t.Fatalf("expected prefix-adjusted ORDER BY (ts, id), got: %v", f.selectSQLs)
	}
}

func TestOBTimeProxyBoundRunAndRouteFailureFreezes(t *testing.T) {
	ctx := context.Background()
	cutoff := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	f := &obTimeScript{
		t:       t,
		proxyID: 55501,
		cols:    obTimeDefaultCols("ts", "datetime"),
		pkCols:  []string{"tenant_id", "id"},
		indexCols: []obTimeIndexCol{
			{name: "ix_ts", seq: 1, col: "ts", good: true},
		},
		pages: [][][]driver.Value{
			{{"2026-06-14 01:00:00", []byte("t1"), []byte("10")}},
			nil,
		},
	}
	conn := f.conn(201)
	spec := Spec{
		Target: Target{
			Resource:   "ob-cluster-1",
			ServerUUID: "ob-tenant:bound-target:1002",
			Schema:     "app",
			Table:      "events",
		},
		Strategy:   OBTime,
		TimeColumn: "ts",
		CutoffUTC:  cutoff,
	}
	var eng OBEngine
	plan, err := eng.Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("Plan failed: %v", err)
	}
	// Clean proxy bound run
	runner, sessions, err := eng.NewBoundRun(ctx, []*sql.Conn{conn}, OBRequest{
		Binding: Binding{TaskID: "1", RunID: "20", UnitID: "u1", ApprovedDigest: plan.Digest, Epoch: 1},
		Plan:    plan,
		Writers: []Session{{
			Target:       plan.Spec.Target,
			Worker:       "w1",
			ConnectionID: 201,
			OBRoute:      OBRoute{Backend: 201, Proxy: 55501},
		}},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 10, RowsPerSec: 100, Statement: 2 * time.Second, Receipt: 2 * time.Second},
		NextNumber: 1,
	}, OBHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(context.Context, Receipt) error { return nil },
	})
	if err != nil || len(sessions) != 1 {
		t.Fatalf("NewBoundRun failed: %v sessions=%d", err, len(sessions))
	}
	res, err := runner.Run(ctx)
	if err != nil || res.ConfirmedRows != 1 {
		t.Fatalf("proxy Run failed: %+v err=%v", res, err)
	}

	// Post-DELETE route failure must freeze with unknown outcome
	f.pageIdx = 0
	f.deleteCalls = 0
	f.failRoute = true
	runner2, _, err := eng.NewBoundRun(ctx, []*sql.Conn{conn}, OBRequest{
		Binding: Binding{TaskID: "1", RunID: "21", UnitID: "u1", ApprovedDigest: plan.Digest, Epoch: 1},
		Plan:    plan,
		Writers: []Session{{
			Target:       plan.Spec.Target,
			Worker:       "w1",
			ConnectionID: 201,
			OBRoute:      OBRoute{Backend: 201, Proxy: 55501},
		}},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 10, RowsPerSec: 100, Statement: 2 * time.Second, Receipt: 2 * time.Second},
		NextNumber: 1,
	}, OBHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(context.Context, Receipt) error { return nil },
	})
	if err != nil {
		t.Fatalf("NewBoundRun 2 failed: %v", err)
	}
	res2, err2 := runner2.Run(ctx)
	if err2 == nil || !res2.Frozen || res2.StructureStage != "ob_tx_commit_route" {
		t.Fatalf("expected frozen ob_tx_commit_route, got res=%+v err=%v", res2, err2)
	}
}

func TestOBTimeFailClosedRejections(t *testing.T) {
	ctx := context.Background()
	cutoff := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	baseSpec := Spec{
		Target: Target{
			Resource:   "ob-cluster-1",
			ServerUUID: "ob-tenant:bound-target:1002",
			Schema:     "app",
			Table:      "events",
		},
		Strategy:   OBTime,
		TimeColumn: "ts",
		CutoffUTC:  cutoff,
	}
	var eng OBEngine

	t.Run("rejects_partitioned_table", func(t *testing.T) {
		f := &obTimeScript{
			t: t, partitioned: true,
			cols:      obTimeDefaultCols("ts", "datetime"),
			pkCols:    []string{"tenant_id", "id"},
			indexCols: []obTimeIndexCol{{name: "ix_ts", seq: 1, col: "ts", good: true}},
		}
		if _, err := eng.Plan(ctx, f.conn(1), baseSpec, CountRequest{Cap: 10, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure for partitioned table, got %v", err)
		}
	})

	t.Run("rejects_9_col_pk", func(t *testing.T) {
		var cols []obTimeColDef
		var pks []string
		for i := 1; i <= 9; i++ {
			name := fmt.Sprintf("k%d", i)
			cols = append(cols, obTimeColDef{name: name, sqlType: "bigint", key: "PRI", nullable: "NO"})
			pks = append(pks, name)
		}
		cols = append(cols, obTimeColDef{name: "ts", sqlType: "datetime", nullable: "NO"})
		f := &obTimeScript{
			t: t, cols: cols, pkCols: pks,
			indexCols: []obTimeIndexCol{{name: "ix_ts", seq: 1, col: "ts", good: true}},
		}
		if _, err := eng.Plan(ctx, f.conn(1), baseSpec, CountRequest{Cap: 10, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure for 9-col PK, got %v", err)
		}
	})

	t.Run("accepts_8_col_pk", func(t *testing.T) {
		var cols []obTimeColDef
		var pks []string
		for i := 1; i <= 8; i++ {
			name := fmt.Sprintf("k%d", i)
			cols = append(cols, obTimeColDef{name: name, sqlType: "bigint", key: "PRI", nullable: "NO"})
			pks = append(pks, name)
		}
		cols = append(cols, obTimeColDef{name: "ts", sqlType: "datetime", nullable: "NO"})
		f := &obTimeScript{
			t: t, cols: cols, pkCols: pks,
			indexCols: []obTimeIndexCol{{name: "ix_ts", seq: 1, col: "ts", good: true}},
		}
		plan, err := eng.Plan(ctx, f.conn(1), baseSpec, CountRequest{Cap: 10, Timeout: time.Second})
		if err != nil || len(plan.PK) != 8 {
			t.Fatalf("expected 8-col PK plan to succeed, got len=%d err=%v", len(plan.PK), err)
		}
	})

	t.Run("rejects_total_non_int_pk_over_2048", func(t *testing.T) {
		var cols []obTimeColDef
		var pks []string
		for i := 1; i <= 5; i++ {
			name := fmt.Sprintf("k%d", i)
			cols = append(cols, obTimeColDef{name: name, sqlType: "varchar(128)", key: "PRI", nullable: "NO", collation: "utf8mb4_bin", maxBytes: 512})
			pks = append(pks, name)
		}
		cols = append(cols, obTimeColDef{name: "ts", sqlType: "datetime", nullable: "NO"})
		f := &obTimeScript{
			t: t, cols: cols, pkCols: pks,
			indexCols: []obTimeIndexCol{{name: "ix_ts", seq: 1, col: "ts", good: true}},
		}
		if _, err := eng.Plan(ctx, f.conn(1), baseSpec, CountRequest{Cap: 10, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure for >2048 non-int PK bytes, got %v", err)
		}
	})

	t.Run("rejects_intervening_non_pk_suffix_in_index", func(t *testing.T) {
		cols := append(obTimeDefaultCols("ts", "datetime"), obTimeColDef{name: "status", sqlType: "int", nullable: "NO"})
		f := &obTimeScript{
			t: t, cols: cols, pkCols: []string{"tenant_id", "id"},
			indexCols: []obTimeIndexCol{
				{name: "ix_ts", seq: 1, col: "ts", good: true},
				{name: "ix_ts", seq: 2, col: "status", good: true},
			},
		}
		if _, err := eng.Plan(ctx, f.conn(1), baseSpec, CountRequest{Cap: 10, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure for intervening non-PK suffix, got %v", err)
		}
	})

	for _, fault := range []string{"full", "sort", "global", "wrong_index", "exchange", "multi_part"} {
		t.Run("rejects_explain_"+fault, func(t *testing.T) {
			f := &obTimeScript{
				t: t, explainOp: fault,
				cols:      obTimeDefaultCols("ts", "datetime"),
				pkCols:    []string{"tenant_id", "id"},
				indexCols: []obTimeIndexCol{{name: "ix_ts", seq: 1, col: "ts", good: true}},
			}
			if _, err := eng.Plan(ctx, f.conn(1), baseSpec, CountRequest{Cap: 10, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
				t.Fatalf("expected ErrStructure for explain fault %s, got %v", fault, err)
			}
		})
	}

	t.Run("unknown_commit_freezes", func(t *testing.T) {
		f := &obTimeScript{
			t: t, failCommit: true,
			cols:      obTimeDefaultCols("ts", "datetime"),
			pkCols:    []string{"tenant_id", "id"},
			indexCols: []obTimeIndexCol{{name: "ix_ts", seq: 1, col: "ts", good: true}},
			pages: [][][]driver.Value{
				{{"2026-06-14 01:00:00", []byte("t1"), []byte("10")}},
			},
		}
		conn := f.conn(103)
		plan, err := eng.Plan(ctx, conn, baseSpec, CountRequest{Cap: 10, Timeout: time.Second})
		if err != nil {
			t.Fatalf("Plan failed: %v", err)
		}
		sess, err := eng.Acquire(ctx, conn, plan.Spec.Target, "w1")
		if err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}
		runner, err := eng.NewRun(ctx, []*sql.Conn{conn}, OBRequest{
			Binding:    Binding{TaskID: "1", RunID: "30", UnitID: "u1", ApprovedDigest: plan.Digest, Epoch: 1},
			Plan:       plan,
			Writers:    []Session{sess},
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 10, RowsPerSec: 100, Statement: 2 * time.Second, Receipt: 2 * time.Second},
			NextNumber: 1,
		}, OBHooks{
			BeforeBatch: func(context.Context, Batch) error { return nil },
			BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
				return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
			},
			AfterCommit: func(context.Context, Receipt) error { return nil },
		})
		if err != nil {
			t.Fatalf("NewRun failed: %v", err)
		}
		res, err := runner.Run(ctx)
		if !errors.Is(err, ErrCommitUnknown) || !res.Frozen {
			t.Fatalf("expected ErrCommitUnknown + Frozen, got res=%+v err=%v", res, err)
		}
	})

	t.Run("tablet_drift_rejects_next_batch", func(t *testing.T) {
		f := &obTimeScript{
			t: t, driftTablet: true,
			cols:      obTimeDefaultCols("ts", "datetime"),
			pkCols:    []string{"tenant_id", "id"},
			indexCols: []obTimeIndexCol{{name: "ix_ts", seq: 1, col: "ts", good: true}},
			pages: [][][]driver.Value{
				{{"2026-06-14 01:00:00", []byte("t1"), []byte("10")}},
				{{"2026-06-14 02:00:00", []byte("t1"), []byte("11")}},
			},
		}
		conn := f.conn(104)
		plan, err := eng.Plan(ctx, conn, baseSpec, CountRequest{Cap: 10, Timeout: time.Second})
		if err != nil {
			t.Fatalf("Plan failed: %v", err)
		}
		sess, err := eng.Acquire(ctx, conn, plan.Spec.Target, "w1")
		if err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}
		runner, err := eng.NewRun(ctx, []*sql.Conn{conn}, OBRequest{
			Binding:    Binding{TaskID: "1", RunID: "31", UnitID: "u1", ApprovedDigest: plan.Digest, Epoch: 1},
			Plan:       plan,
			Writers:    []Session{sess},
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 1, RowsPerSec: 100, Statement: 2 * time.Second, Receipt: 2 * time.Second},
			NextNumber: 1,
		}, OBHooks{
			BeforeBatch: func(context.Context, Batch) error { return nil },
			BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
				return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
			},
			AfterCommit: func(context.Context, Receipt) error { return nil },
		})
		if err != nil {
			t.Fatalf("NewRun failed: %v", err)
		}
		res, err := runner.Run(ctx)
		if !errors.Is(err, ErrStructure) || res.StructureStage != "ob_batch_drift" || res.ConfirmedRows != 1 {
			t.Fatalf("expected ErrStructure/ob_batch_drift after batch 1, got res=%+v err=%v", res, err)
		}
	})
}
