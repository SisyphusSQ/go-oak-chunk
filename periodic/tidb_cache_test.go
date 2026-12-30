package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

type tidbCacheHarness struct {
	t               *testing.T
	conn            *sql.Conn
	version         string
	connectionID    int64
	tableID         int64
	trx             bool
	explains        int
	selects         int
	rechecks        int
	rechecksInTx    int
	begins          int
	locks           int
	deletes         int
	commits         int
	rollbacks       int
	batchSQLCounts  []int
	currentBatchSQL int
	failDeleteAt    int
	failReadAt      int
	driftTableAt    int
	totalRows       int64
	deletedUpTo     int64
	dateIndex       bool
	grouped         bool
	groupRows       map[string][]int64
	groupOrder      []string
	groupDeleted    map[string]int64
	onBatchStart    func(batchNum int)
}

func newTiDBCacheHarness(t *testing.T, totalRows int64) *tidbCacheHarness {
	t.Helper()
	h := &tidbCacheHarness{
		t:            t,
		version:      "8.0.11-TiDB-v7.1.5",
		connectionID: 13,
		tableID:      31,
		totalRows:    totalRows,
	}
	h.conn = newScriptConn(t, &mysqlScript{
		query: h.query,
		exec:  h.exec,
		begin: func() error {
			h.trx = true
			h.begins++
			h.currentBatchSQL++
			return nil
		},
		commit: func() error {
			h.trx = false
			h.commits++
			h.currentBatchSQL++
			return nil
		},
		rollback: func() error {
			h.trx = false
			h.rollbacks++
			h.currentBatchSQL++
			return nil
		},
	})
	return h
}

func (h *tidbCacheHarness) countQuery() {
	h.currentBatchSQL++
}

func (h *tidbCacheHarness) query(q string, a []driver.NamedValue) (driver.Rows, error) {
	h.countQuery()
	switch {
	case q == tidbIdentitySQL+",@@global.tidb_mem_oom_action":
		if h.trx {
			h.rechecksInTx++
		}
		return mysqlRows("cluster,user,schema,conn,zone,version,auto,quota,oom",
			[]driver.Value{TiDBClusterIdentity, "test@%", "app", h.connectionID, "+00:00", h.version, int64(1), int64(100 << 20), "cancel"}), nil
	case q == tidbIdentitySQL:
		if h.trx {
			h.rechecksInTx++
		}
		return mysqlRows("cluster,user,schema,conn,zone,version,auto,quota",
			[]driver.Value{TiDBClusterIdentity, "test@%", "app", h.connectionID, "+00:00", h.version, int64(1), int64(100 << 20)}), nil
	case q == "SELECT @@global.tidb_mem_oom_action":
		return mysqlRows("oom", []driver.Value{"cancel"}), nil
	case q == tidbPhysicalSQL:
		h.rechecks++
		if h.trx {
			h.rechecksInTx++
		}
		id := h.tableID
		if h.driftTableAt > 0 && h.rechecks >= h.driftTableAt {
			id++
		}
		return mysqlRows("engine,pk,id", []driver.Value{"InnoDB", "CLUSTERED", id}), nil
	case q == tidbSafetySQL:
		if h.trx {
			h.rechecksInTx++
		}
		return mysqlRows("visible,fk,trigger", []driver.Value{int64(1), int64(0), int64(0)}), nil
	case strings.HasPrefix(q, tidbColumnsSQL):
		if h.trx {
			h.rechecksInTx++
		}
		timeType, coll := "datetime(6)", ""
		prec := int64(6)
		if h.dateIndex || h.grouped {
			timeType, coll, prec = "varchar(32)", "utf8mb4_bin", 0
		}
		data := [][]driver.Value{
			{"id", "bigint", "", int64(0), int64(0), "", "NO", int64(1), nil},
			{"ts", timeType, coll, int64(128), prec, "", "YES", nil, nil},
		}
		return mysqlRows("name,type,coll,size,precision,extra,nullable,seq,prefix", data...), nil
	case strings.HasPrefix(q, "SELECT CASE WHEN"):
		if h.trx {
			h.rechecksInTx++
		}
		return mysqlRows("verified", []driver.Value{int64(1)}), nil
	case q == tidbGroupSQL:
		if h.trx {
			h.rechecksInTx++
		}
		if h.dateIndex {
			return mysqlRows("index,id,seq,nonunique,type,order,visible,prefix,name,kind,collation,width,nullable,extra",
				[]driver.Value{"idx_dt", int64(7), int64(1), int64(1), "BTREE", "A", "YES", nil, "ts", "varchar(32)", "utf8mb4_bin", int64(128), "YES", ""},
				[]driver.Value{"idx_dt", int64(7), int64(2), int64(1), "BTREE", "A", "YES", nil, "extra", "int", nil, nil, "NO", ""},
			), nil
		}
		return mysqlRows("index,id,seq,nonunique,type,order,visible,prefix,name,kind,collation,width,nullable,extra",
			[]driver.Value{"idx_g_dt", int64(9), int64(1), int64(1), "BTREE", "A", "YES", nil, "g", "varchar(32)", "utf8mb4_bin", int64(128), "NO", ""},
			[]driver.Value{"idx_g_dt", int64(9), int64(2), int64(1), "BTREE", "A", "YES", nil, "ts", "varchar(32)", "utf8mb4_bin", int64(128), "YES", ""},
		), nil
	case strings.Contains(q, "AS sample"):
		return mysqlRows("ts", []driver.Value{"2024-01-01"}), nil
	case strings.Contains(q, " DESC LIMIT 1"):
		return mysqlRows("id", []driver.Value{fmt.Sprint(h.totalRows)}), nil
	case strings.HasPrefix(q, "EXPLAIN "):
		h.explains++
		if h.dateIndex {
			floor := "-inf"
			if strings.Contains(q, "`ts` >= ?") {
				floor = fmt.Sprintf("%q", a[0].Value.(string))
			}
			desc := fmt.Sprintf("range:[%s,\"2026-01-02\"), keep order:true", floor)
			return mysqlRows("id,access object,operator info",
				[]driver.Value{"Limit_1", "", "count:1"},
				[]driver.Value{"IndexRangeScan_2", "table:events, index:idx_dt(ts, extra)", desc},
			), nil
		}
		if h.grouped {
			if strings.HasSuffix(q, "ORDER BY `g` LIMIT 1") {
				var rng string
				if strings.Contains(q, "`g` > ?") {
					rng = fmt.Sprintf("(%q,+inf]", a[0].Value.(string))
				} else {
					rng = `["",+inf]`
				}
				return mysqlRows("id,access object,operator info",
					[]driver.Value{"Limit_1", "", "count:1"},
					[]driver.Value{"IndexRangeScan_2", "table:events, index:idx_g_dt(g, ts)", "range:" + rng + ", keep order:true"},
				), nil
			}
			g := a[0].Value.(string)
			floor := "-inf"
			if strings.Contains(q, "`ts` >= ?") {
				floor = fmt.Sprintf("%q", a[1].Value.(string))
			}
			desc := fmt.Sprintf("range:[%q %s,%q \"2026-01-02\"), keep order:true", g, floor, g)
			return mysqlRows("id,access object,operator info",
				[]driver.Value{"Limit_1", "", "count:1"},
				[]driver.Value{"IndexRangeScan_2", "table:events, index:idx_g_dt(g, ts)", desc},
			), nil
		}
		return mysqlRows("id,access object,operator info",
			[]driver.Value{"Limit_1", "", "count:1"},
			[]driver.Value{"└─TableRangeScan_2", "table:events", "keep order:true"},
		), nil
	case strings.Contains(q, "AS eligible"):
		return mysqlRows("n", []driver.Value{int64(2)}), nil
	case strings.HasSuffix(q, "FOR UPDATE"):
		h.locks++
		idCount := len(a) - 1
		if h.grouped {
			idCount = len(a) - 2
		}
		rows := make([][]driver.Value, 0, idCount)
		for i := range idCount {
			if h.dateIndex || h.grouped {
				rows = append(rows, []driver.Value{fmt.Sprint(a[i].Value), "2024-01-01"})
			} else {
				rows = append(rows, []driver.Value{fmt.Sprint(a[i].Value)})
			}
		}
		if h.dateIndex || h.grouped {
			return mysqlRows("id,ts", rows...), nil
		}
		return mysqlRows("id", rows...), nil
	case strings.HasPrefix(q, "SELECT /*+ MAX_EXECUTION_TIME("):
		if h.grouped && strings.HasSuffix(q, "ORDER BY `g` LIMIT 1") {
			if strings.Contains(q, "`g` > ?") {
				prev := a[0].Value.(string)
				for _, g := range h.groupOrder {
					if g > prev {
						return mysqlRows("g", []driver.Value{g}), nil
					}
				}
				return mysqlRows("g"), nil
			}
			if len(h.groupOrder) == 0 {
				return mysqlRows("g"), nil
			}
			return mysqlRows("g", []driver.Value{h.groupOrder[0]}), nil
		}
		h.selects++
		if h.failReadAt > 0 && h.selects == h.failReadAt {
			return nil, errors.New("candidate read failed")
		}
		limit := a[len(a)-1].Value.(int64)
		if h.dateIndex {
			var rows [][]driver.Value
			for id := h.deletedUpTo + 1; id <= h.totalRows && int64(len(rows)) < limit; id++ {
				rows = append(rows, []driver.Value{"2024-01-01", fmt.Sprint(id)})
			}
			return mysqlRows("ts,id", rows...), nil
		}
		if h.grouped {
			g := a[0].Value.(string)
			ids := h.groupRows[g]
			del := h.groupDeleted[g]
			var rows [][]driver.Value
			for _, id := range ids {
				if id <= del {
					continue
				}
				rows = append(rows, []driver.Value{"2024-01-01", fmt.Sprint(id)})
				if int64(len(rows)) == limit {
					break
				}
			}
			return mysqlRows("ts,id", rows...), nil
		}
		after := int64(0)
		if strings.Contains(q, "AND `id` > ?") {
			after = a[1].Value.(int64)
		}
		var rows [][]driver.Value
		for id := after + 1; id <= h.totalRows && int64(len(rows)) < limit; id++ {
			rows = append(rows, []driver.Value{fmt.Sprint(id)})
		}
		return mysqlRows("id", rows...), nil
	}
	h.t.Fatalf("unexpected SQL: %s", q)
	return nil, nil
}

func (h *tidbCacheHarness) exec(q string, a []driver.NamedValue) (driver.Result, error) {
	h.currentBatchSQL++
	h.deletes++
	if h.failDeleteAt > 0 && h.deletes == h.failDeleteAt {
		return nil, &mysql.MySQLError{Number: 9007, Message: "write conflict"}
	}
	n := a[len(a)-1].Value.(int64)
	if h.dateIndex {
		h.deletedUpTo += n
	} else if h.grouped {
		g := a[1].Value.(string)
		lastID := a[len(a)-2].Value.(int64)
		h.groupDeleted[g] = lastID
	}
	return driver.RowsAffected(n), nil
}

func (h *tidbCacheHarness) hooks(onScan func(TiDBScanStats), releaseLockWait func(context.Context, Batch, BatchDiagnostic) error) TiDBHooks {
	return TiDBHooks{
		OnScan: onScan,
		BeforeBatch: func(_ context.Context, b Batch) error {
			if h.onBatchStart != nil {
				h.onBatchStart(b.Number)
			}
			return nil
		},
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		BeforeCommit: func(_ context.Context, _ Batch) error { return nil },
		AfterCommit: func(_ context.Context, _ Receipt) error {
			h.batchSQLCounts = append(h.batchSQLCounts, h.currentBatchSQL)
			h.currentBatchSQL = 0
			return nil
		},
		ReleaseLockWait: releaseLockWait,
	}
}

func (h *tidbCacheHarness) resetRunCounters() {
	h.explains, h.selects, h.rechecks, h.rechecksInTx = 0, 0, 0, 0
	h.begins, h.locks, h.deletes, h.commits, h.rollbacks = 0, 0, 0, 0, 0
	h.batchSQLCounts = nil
	h.currentBatchSQL = 0
}

func TestTiDBExplainCachePrimaryAndLimitChange(t *testing.T) {
	ctx := context.Background()
	e := TiDBEngine{CompactChecks: true}
	h := newTiDBCacheHarness(t, 11)
	spec := Spec{
		Strategy:   TiDBTuple,
		Target:     tidbTestTarget,
		TimeColumn: "ts",
		CutoffUTC:  time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
	}
	plan, err := e.Plan(ctx, h.conn, spec, CountRequest{Cap: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := e.Acquire(ctx, h.conn, plan.Spec.Target, "lease")
	if err != nil {
		t.Fatal(err)
	}
	rowsBudget := int64(11)
	req := TiDBRequest{
		Plan:       plan,
		Writer:     writer,
		Binding:    Binding{TaskID: "1", RunID: "2", UnitID: "3", Epoch: 1, ApprovedDigest: plan.Digest},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 2, RowsPerSec: 30000, Rows: &rowsBudget, Statement: time.Second, Receipt: time.Second},
		NextNumber: 1,
	}
	runner, err := e.NewRun(ctx, h.conn, req, h.hooks(nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	h.resetRunCounters()

	out, err := runner.Run(ctx)
	if err != nil || out.Reason != oak.ControlledBudgetReached || out.Batches != 6 || out.ConfirmedRows != 11 {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	// Batch 1 (after==nil, limit 2) -> EXPLAIN #1
	// Batch 2 (after!=nil, limit 2) -> EXPLAIN #2
	// Batches 3..5 (same stmt, limit 2) -> cached (0 EXPLAINs)
	// Batch 6 (remaining rows=1 -> limit 1) -> EXPLAIN #3
	if h.explains != 3 || h.selects != 6 {
		t.Fatalf("explains=%d selects=%d, want 3 and 6", h.explains, h.selects)
	}
	// Recheck ran once on batch 1 outside tx, cached on batches 2..6.
	if h.rechecks != 1 || h.rechecksInTx != 0 {
		t.Fatalf("rechecks=%d rechecksInTx=%d, want 1 and 0", h.rechecks, h.rechecksInTx)
	}
	// Steady-state batches 3..5 execute exactly 5 target SQL round trips:
	// SELECT + BEGIN + FOR UPDATE + DELETE + COMMIT.
	for _, idx := range []int{2, 3, 4} {
		if h.batchSQLCounts[idx] != 5 {
			t.Fatalf("batch %d target SQL round-trips = %d, want 5 (all=%v)", idx+1, h.batchSQLCounts[idx], h.batchSQLCounts)
		}
	}
}

func TestTiDBExplainCacheDateIndexSteadyRoundTrips(t *testing.T) {
	ctx := context.Background()
	e := TiDBEngine{CompactChecks: true}
	h := newTiDBCacheHarness(t, 20)
	h.dateIndex = true
	spec := Spec{
		Strategy:   TiDBTuple,
		Target:     tidbTestTarget,
		TimeColumn: "ts",
		CutoffUTC:  time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		TiDBScan: &TiDBScan{
			GroupIndex: "auto", MaxGroups: 16, AllowPrimary: true, ProbeTimeout: 5 * time.Second,
			PageRows: 5000, RowsPerSec: 100000, RequestsPerSec: 1000, GroupDatePrefix: true,
		},
	}
	plan, err := e.PlanWithPreview(ctx, h.conn, spec, CountRequest{Cap: 1, Timeout: 5 * time.Second}, TiDBPreview{AllowDateIndex: true})
	if err != nil || !plan.UsesDateIndex() {
		t.Fatalf("plan=%+v err=%v", plan, err)
	}
	writer, err := e.Acquire(ctx, h.conn, plan.Spec.Target, "lease")
	if err != nil {
		t.Fatal(err)
	}
	req := TiDBRequest{
		Plan:       plan,
		Writer:     writer,
		Binding:    Binding{TaskID: "1", RunID: "2", UnitID: "3", Epoch: 1, ApprovedDigest: plan.Digest},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 2, RowsPerSec: 30000, Statement: 5 * time.Second, Receipt: time.Second},
		NextNumber: 1,
	}
	var lastStats TiDBScanStats
	runner, err := e.NewRun(ctx, h.conn, req, h.hooks(func(s TiDBScanStats) { lastStats = s }, nil))
	if err != nil {
		t.Fatal(err)
	}
	h.resetRunCounters()

	out, err := runner.Run(ctx)
	if err != nil || out.Reason != oak.ControlledExhausted || out.Batches != 10 || out.ConfirmedRows != 20 {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	// Batch 1 (dt < ?) -> EXPLAIN #1
	// Batch 2 (dt >= ? AND dt < ?) -> EXPLAIN #2
	// Batches 3..10 + final empty page (same template, limit 2) -> cached (0 EXPLAINs)
	if h.explains != 2 || h.selects != 11 {
		t.Fatalf("explains=%d selects=%d, want 2 and 11", h.explains, h.selects)
	}
	// TiDBScanStats.Requests counts actual EXPLAIN + SELECT requests sent (2 + 11 = 13, vs 22 without cache).
	if lastStats.Requests != 13 || lastStats.Rows != 20 || lastStats.EmptyPages != 1 {
		t.Fatalf("scanStats=%+v, want Requests=13 Rows=20 EmptyPages=1", lastStats)
	}
	// Recheck: 1 on batch 1 (outside lock) + 1 on final exhaustion (outside lock); 0 inside FOR UPDATE.
	if h.rechecks != 2 || h.rechecksInTx != 0 {
		t.Fatalf("rechecks=%d rechecksInTx=%d, want 2 and 0", h.rechecks, h.rechecksInTx)
	}
	// Steady-state batches 3..10 (indices 2..9) perform exactly 5 target SQL round-trips each
	// (SELECT + BEGIN + FOR UPDATE + DELETE + COMMIT), down from 12 before P0-1.
	for i := 2; i < 10; i++ {
		if h.batchSQLCounts[i] != 5 {
			t.Fatalf("batch %d target SQL round-trips = %d, want 5 (all=%v)", i+1, h.batchSQLCounts[i], h.batchSQLCounts)
		}
	}
}

func TestTiDBExplainCacheInvalidatedOnGroupChange(t *testing.T) {
	ctx := context.Background()
	e := TiDBEngine{CompactChecks: true}
	h := newTiDBCacheHarness(t, 12)
	h.grouped = true
	h.groupOrder = []string{"g1", "g2"}
	h.groupRows = map[string][]int64{
		"g1": {1, 2, 3, 4, 5, 6},
		"g2": {7, 8, 9, 10, 11, 12},
	}
	h.groupDeleted = map[string]int64{}
	spec := Spec{
		Strategy:   TiDBTuple,
		Target:     tidbTestTarget,
		TimeColumn: "ts",
		CutoffUTC:  time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		TiDBScan: &TiDBScan{
			GroupIndex: "auto", MaxGroups: 16, AllowPrimary: true, ProbeTimeout: 5 * time.Second,
			PageRows: 5000, RowsPerSec: 100000, RequestsPerSec: 1000, GroupDatePrefix: true,
		},
	}
	plan, err := e.Plan(ctx, h.conn, spec, CountRequest{Cap: 1, Timeout: 5 * time.Second})
	if err != nil || len(plan.GroupColumns) != 2 {
		t.Fatalf("plan=%+v err=%v", plan, err)
	}
	writer, err := e.Acquire(ctx, h.conn, plan.Spec.Target, "lease")
	if err != nil {
		t.Fatal(err)
	}
	req := TiDBRequest{
		Plan:       plan,
		Writer:     writer,
		Binding:    Binding{TaskID: "1", RunID: "2", UnitID: "3", Epoch: 1, ApprovedDigest: plan.Digest},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 2, RowsPerSec: 30000, Statement: 5 * time.Second, Receipt: time.Second},
		NextNumber: 1,
	}
	runner, err := e.NewRun(ctx, h.conn, req, h.hooks(nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	h.resetRunCounters()

	out, err := runner.Run(ctx)
	if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 12 {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	// Group discovery seeks (3 seeks: g1, g2, exhausted) -> 3 discovery EXPLAINs.
	// Group g1: batch 1 (EXPLAIN), batch 2 (EXPLAIN), batch 3 (cached), empty page (cached) -> 2 page EXPLAINs.
	// Group g2 (new group invalidates cache even with identical SQL template):
	//   batch 1 (EXPLAIN), batch 2 (EXPLAIN), batch 3 (cached), empty page (cached) -> 2 page EXPLAINs.
	// Total EXPLAINs = 3 + 2 + 2 = 7 (vs 11 without cache).
	if h.explains != 7 {
		t.Fatalf("explains=%d, want 7 (3 discovery + 2 for g1 + 2 for g2)", h.explains)
	}
	if h.rechecksInTx != 0 {
		t.Fatalf("rechecksInTx=%d, want 0", h.rechecksInTx)
	}
}

func TestTiDBRecheckBatchAndTTLCacheAndInvalidation(t *testing.T) {
	t.Run("50_batch_boundary_and_outside_lock", func(t *testing.T) {
		ctx := context.Background()
		e := TiDBEngine{CompactChecks: true}
		h := newTiDBCacheHarness(t, 55)
		spec := Spec{
			Strategy:   TiDBTuple,
			Target:     tidbTestTarget,
			TimeColumn: "ts",
			CutoffUTC:  time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		}
		plan, err := e.Plan(ctx, h.conn, spec, CountRequest{Cap: 1, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		writer, err := e.Acquire(ctx, h.conn, plan.Spec.Target, "lease")
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{
			Plan:       plan,
			Writer:     writer,
			Binding:    Binding{TaskID: "1", RunID: "2", UnitID: "3", Epoch: 1, ApprovedDigest: plan.Digest},
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 1, RowsPerSec: 30000, Statement: time.Second, Receipt: time.Second},
			NextNumber: 1,
		}
		runner, err := e.NewRun(ctx, h.conn, req, h.hooks(nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		tr := runner.(*tidbRun)
		fixedNow := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
		tr.nowFn = func() time.Time { return fixedNow }
		h.resetRunCounters()

		out, err := runner.Run(ctx)
		if err != nil || out.Reason != oak.ControlledExhausted || out.Batches != 55 || out.ConfirmedRows != 55 {
			t.Fatalf("out=%+v err=%v", out, err)
		}
		// Batch 1 rechecks (#1), batches 2..50 reuse cache, batch 51 hits 50-batch ceiling (#2), batches 52..55 reuse cache.
		if h.rechecks != 2 || h.rechecksInTx != 0 {
			t.Fatalf("rechecks=%d rechecksInTx=%d, want 2 and 0", h.rechecks, h.rechecksInTx)
		}
		// EXPLAIN runs on batch 1 (no cursor) and batch 2 (with cursor), reused across batches 3..55.
		if h.explains != 2 {
			t.Fatalf("explains=%d, want 2", h.explains)
		}
		for i := 2; i < 50; i++ {
			if h.batchSQLCounts[i] != 5 {
				t.Fatalf("steady batch %d SQL round-trips = %d, want 5", i+1, h.batchSQLCounts[i])
			}
		}
		// Batch 51 ran lock-free recheck (4 compact recheck queries) + 5 normal RTs = 9.
		if h.batchSQLCounts[50] != 9 {
			t.Fatalf("batch 51 SQL round-trips = %d, want 9", h.batchSQLCounts[50])
		}
	})

	t.Run("30s_ttl_expiry_and_clock_step_back", func(t *testing.T) {
		ctx := context.Background()
		e := TiDBEngine{CompactChecks: true}
		h := newTiDBCacheHarness(t, 5)
		spec := Spec{
			Strategy:   TiDBTuple,
			Target:     tidbTestTarget,
			TimeColumn: "ts",
			CutoffUTC:  time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		}
		plan, err := e.Plan(ctx, h.conn, spec, CountRequest{Cap: 1, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		writer, err := e.Acquire(ctx, h.conn, plan.Spec.Target, "lease")
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{
			Plan:       plan,
			Writer:     writer,
			Binding:    Binding{TaskID: "1", RunID: "2", UnitID: "3", Epoch: 1, ApprovedDigest: plan.Digest},
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 1, RowsPerSec: 30000, Statement: time.Second, Receipt: time.Second},
			NextNumber: 1,
		}
		runner, err := e.NewRun(ctx, h.conn, req, h.hooks(nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		tr := runner.(*tidbRun)
		base := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
		now := base
		tr.nowFn = func() time.Time { return now }
		h.onBatchStart = func(batchNum int) {
			switch batchNum {
			case 1:
				now = base
			case 2:
				now = base.Add(29 * time.Second) // still fresh
			case 3:
				now = base.Add(30 * time.Second) // expired -> recheck #2
			case 4:
				now = base.Add(40 * time.Second) // still fresh (10s after #2)
			case 5:
				now = base.Add(25 * time.Second) // clock stepped backward -> fail closed, recheck #3
			}
		}
		h.resetRunCounters()

		out, err := runner.Run(ctx)
		if err != nil || out.Reason != oak.ControlledExhausted || out.Batches != 5 {
			t.Fatalf("out=%+v err=%v", out, err)
		}
		if h.rechecks != 3 || h.rechecksInTx != 0 {
			t.Fatalf("rechecks=%d rechecksInTx=%d, want 3 and 0", h.rechecks, h.rechecksInTx)
		}
	})

	t.Run("ttl_expiry_detects_ddl_drift_before_begin", func(t *testing.T) {
		ctx := context.Background()
		e := TiDBEngine{CompactChecks: true}
		h := newTiDBCacheHarness(t, 4)
		spec := Spec{
			Strategy:   TiDBTuple,
			Target:     tidbTestTarget,
			TimeColumn: "ts",
			CutoffUTC:  time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		}
		plan, err := e.Plan(ctx, h.conn, spec, CountRequest{Cap: 1, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		writer, err := e.Acquire(ctx, h.conn, plan.Spec.Target, "lease")
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{
			Plan:       plan,
			Writer:     writer,
			Binding:    Binding{TaskID: "1", RunID: "2", UnitID: "3", Epoch: 1, ApprovedDigest: plan.Digest},
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 1, RowsPerSec: 30000, Statement: time.Second, Receipt: time.Second},
			NextNumber: 1,
		}
		runner, err := e.NewRun(ctx, h.conn, req, h.hooks(nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		tr := runner.(*tidbRun)
		base := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
		now := base
		tr.nowFn = func() time.Time { return now }
		h.onBatchStart = func(batchNum int) {
			if batchNum == 3 {
				now = base.Add(31 * time.Second)
			}
		}
		h.resetRunCounters()
		h.driftTableAt = 2 // drift triggers on 2nd recheck (batch 3)

		out, err := runner.Run(ctx)
		if !errors.Is(err, ErrIdentity) || out.Phase != "structure" || out.Effect != NoWrite || out.Batches != 2 || h.begins != 2 || h.commits != 2 || h.rollbacks != 0 {
			t.Fatalf("out=%+v err=%v begins=%d commits=%d rollbacks=%d", out, err, h.begins, h.commits, h.rollbacks)
		}
	})

	t.Run("error_and_retry_invalidate_both_caches", func(t *testing.T) {
		ctx := context.Background()
		e := TiDBEngine{CompactChecks: true}
		h := newTiDBCacheHarness(t, 6)
		spec := Spec{
			Strategy:   TiDBTuple,
			Target:     tidbTestTarget,
			TimeColumn: "ts",
			CutoffUTC:  time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		}
		plan, err := e.Plan(ctx, h.conn, spec, CountRequest{Cap: 1, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		writer, err := e.Acquire(ctx, h.conn, plan.Spec.Target, "lease")
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{
			Plan:       plan,
			Writer:     writer,
			Binding:    Binding{TaskID: "1", RunID: "2", UnitID: "3", Epoch: 1, ApprovedDigest: plan.Digest},
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 2, RowsPerSec: 30000, Statement: time.Second, Receipt: time.Second},
			NextNumber: 1,
		}
		var released int
		var explainsBeforeRetry, rechecksBeforeRetry int
		runner, err := e.NewRun(ctx, h.conn, req, h.hooks(nil, func(_ context.Context, _ Batch, d BatchDiagnostic) error {
			released++
			explainsBeforeRetry = h.explains
			rechecksBeforeRetry = h.rechecks
			if d.Phase != "execute" || d.ErrorNumber != 9007 || !d.Registered {
				t.Fatalf("unexpected diagnostic: %+v", d)
			}
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		tr := runner.(*tidbRun)
		tr.lockWait.backoffBase = time.Millisecond
		h.resetRunCounters()
		h.failDeleteAt = 3 // batch 3 (cached EXPLAIN + cached recheck) hits 9007 write conflict

		out, err := runner.Run(ctx)
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 6 || released != 1 || h.rollbacks != 1 {
			t.Fatalf("out=%+v err=%v released=%d rollbacks=%d", out, err, released, h.rollbacks)
		}
		// Before retry (batches 1..3): 2 EXPLAINs (batch 1 & 2; batch 3 hit cache), 1 recheck (batch 1).
		if explainsBeforeRetry != 2 || rechecksBeforeRetry != 1 {
			t.Fatalf("before retry: explains=%d rechecks=%d, want 2 and 1", explainsBeforeRetry, rechecksBeforeRetry)
		}
		// After 9007 rollback, retry MUST re-run BOTH EXPLAIN (#3) and recheck (#2, outside lock),
		// then batch 5 (same limit=1 template) reuses both caches.
		if h.explains != 3 || h.rechecks != 2 || h.rechecksInTx != 0 {
			t.Fatalf("after retry: explains=%d rechecks=%d rechecksInTx=%d, want 3, 2, 0", h.explains, h.rechecks, h.rechecksInTx)
		}
		// Verify steady-state batches reuse cache (batch 5 is steady after retry).
		if !slices.Contains(h.batchSQLCounts, 5) {
			t.Fatalf("expected steady 5-RT batch in %v", h.batchSQLCounts)
		}
	})

	t.Run("resumed_new_run_starts_with_empty_caches", func(t *testing.T) {
		ctx := context.Background()
		e := TiDBEngine{CompactChecks: true}
		h := newTiDBCacheHarness(t, 4)
		spec := Spec{
			Strategy:   TiDBTuple,
			Target:     tidbTestTarget,
			TimeColumn: "ts",
			CutoffUTC:  time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		}
		plan, err := e.Plan(ctx, h.conn, spec, CountRequest{Cap: 1, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		writer, err := e.Acquire(ctx, h.conn, plan.Spec.Target, "lease-1")
		if err != nil {
			t.Fatal(err)
		}
		two := int64(2)
		req := TiDBRequest{
			Plan:       plan,
			Writer:     writer,
			Binding:    Binding{TaskID: "1", RunID: "2", UnitID: "3", Epoch: 1, ApprovedDigest: plan.Digest},
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 1, RowsPerSec: 30000, Rows: &two, Statement: time.Second, Receipt: time.Second},
			NextNumber: 1,
		}
		r1, err := e.NewRun(ctx, h.conn, req, h.hooks(nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		out1, err := r1.Run(ctx)
		if err != nil || out1.ConfirmedRows != 2 {
			t.Fatalf("run1 out=%+v err=%v", out1, err)
		}
		// Simulate reconnect / takeover with a new ConnectionID and NewRun.
		h.connectionID++
		req.Writer.ConnectionID = uint64(h.connectionID)
		req.Writer.Worker = "lease-2"
		req.Binding.Epoch++
		req.Resume = out1.DurableCursor
		req.NextNumber = out1.NextNumber
		req.Confirmed = out1.ConfirmedRows
		req.Remaining.Rows = nil

		h.resetRunCounters()
		r2, err := e.NewRun(ctx, h.conn, req, h.hooks(nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		if h.rechecks != 1 {
			t.Fatalf("NewRun rechecks=%d, want 1", h.rechecks)
		}
		h.resetRunCounters()
		out2, err := r2.Run(ctx)
		if err != nil || out2.Reason != oak.ControlledExhausted || out2.ConfirmedRows != 4 {
			t.Fatalf("run2 out=%+v err=%v", out2, err)
		}
		// First batch of resumed runner MUST run fresh EXPLAIN and fresh lock-free recheck;
		// second batch reuses both.
		if h.explains != 1 || h.rechecks != 1 || h.rechecksInTx != 0 {
			t.Fatalf("resumed run: explains=%d rechecks=%d rechecksInTx=%d, want 1, 1, 0", h.explains, h.rechecks, h.rechecksInTx)
		}
	})

	t.Run("read_error_invalidates_both_caches", func(t *testing.T) {
		ctx := context.Background()
		e := TiDBEngine{CompactChecks: true}
		h := newTiDBCacheHarness(t, 6)
		spec := Spec{
			Strategy:   TiDBTuple,
			Target:     tidbTestTarget,
			TimeColumn: "ts",
			CutoffUTC:  time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		}
		plan, err := e.Plan(ctx, h.conn, spec, CountRequest{Cap: 1, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		writer, err := e.Acquire(ctx, h.conn, plan.Spec.Target, "lease")
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{
			Plan:       plan,
			Writer:     writer,
			Binding:    Binding{TaskID: "1", RunID: "2", UnitID: "3", Epoch: 1, ApprovedDigest: plan.Digest},
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 1, RowsPerSec: 30000, Statement: time.Second, Receipt: time.Second},
			NextNumber: 1,
		}
		runner, err := e.NewRun(ctx, h.conn, req, h.hooks(nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		tr := runner.(*tidbRun)
		h.resetRunCounters()
		h.failReadAt = 3 // batches 1..2 warm both caches; batch 3 read fails

		out, err := runner.Run(ctx)
		if !errors.Is(err, ErrCandidate) || out.Batches != 2 {
			t.Fatalf("out=%+v err=%v", out, err)
		}
		if tr.explainCache.valid || !tr.recheckedAt.IsZero() || tr.batchesSinceRecheck != 0 {
			t.Fatalf("expected both caches invalidated on read error, got explainValid=%v recheckedAt=%v batches=%d",
				tr.explainCache.valid, tr.recheckedAt, tr.batchesSinceRecheck)
		}
	})
}
