package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

func TestTiDBThroughputOptionsValidation(t *testing.T) {
	base := func() (TiDBRequest, TiDBHooks) {
		p := dateFixture(t)
		p.Index, p.Prefix = "by_time", []string{"g", "ts"}
		p.GroupColumns = []TiDBGroupColumn{
			{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}},
			{Column: p.Time},
		}
		p.HighKey = [][]byte{[]byte("100")}
		p.Count = Count{At: time.Now().UTC(), State: "at_least", Rows: 1}
		p.Spec.Target.TableID = "31"
		p.Spec.Target.AccountDigest = "abc"
		var err error
		p.Digest, err = p.digest()
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{
			Plan:       p,
			Binding:    Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:     Session{Target: p.Spec.Target, ConnectionID: 13, Worker: "lease"},
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber: 1,
		}
		hooks := TiDBHooks{
			BeforeBatch:     func(context.Context, Batch) error { return nil },
			BeforeStatement: func(context.Context, Batch) (StatementPermit, error) { return StatementPermit{}, nil },
			BeforeCommit:    func(context.Context, Batch) error { return nil },
			AfterCommit:     func(context.Context, Receipt) error { return nil },
		}
		return req, hooks
	}

	req, hooks := base()
	if err := tidbValidate(req, hooks); err != nil {
		t.Fatalf("legacy defaults rejected: %v", err)
	}

	req, hooks = base()
	req.UseDateReadAhead = true
	req.PlanRecheckInterval = 5 * time.Second
	req.PlanRecheckBatches = 20
	req.DateReadAheadBatches = 8
	req.DateReadAheadTTL = 6 * time.Second
	req.ExplainReusePages = 16
	req.SlowScanThreshold = time.Second
	if err := tidbValidate(req, hooks); err != nil {
		t.Fatalf("valid throughput options rejected: %v", err)
	}

	invalidCases := []struct {
		name   string
		mutate func(*TiDBRequest)
	}{
		{"negative_recheck_interval", func(r *TiDBRequest) { r.PlanRecheckInterval = -time.Second }},
		{"excessive_recheck_interval", func(r *TiDBRequest) { r.PlanRecheckInterval = 31 * time.Second }},
		{"negative_recheck_batches", func(r *TiDBRequest) { r.PlanRecheckInterval = time.Second; r.PlanRecheckBatches = -1 }},
		{"excessive_recheck_batches", func(r *TiDBRequest) { r.PlanRecheckInterval = time.Second; r.PlanRecheckBatches = 101 }},
		{"recheck_batches_without_interval", func(r *TiDBRequest) { r.PlanRecheckBatches = 10 }},
		{"negative_read_ahead_batches", func(r *TiDBRequest) { r.UseDateReadAhead = true; r.DateReadAheadBatches = -1 }},
		{"one_read_ahead_batch", func(r *TiDBRequest) { r.UseDateReadAhead = true; r.DateReadAheadBatches = 1 }},
		{"excessive_read_ahead_batches", func(r *TiDBRequest) { r.UseDateReadAhead = true; r.DateReadAheadBatches = 9 }},
		{"read_ahead_batches_without_opt_in", func(r *TiDBRequest) { r.DateReadAheadBatches = 4 }},
		{"read_ahead_ttl_without_batches", func(r *TiDBRequest) { r.UseDateReadAhead = true; r.DateReadAheadTTL = 6 * time.Second }},
		{"read_ahead_ttl_too_short", func(r *TiDBRequest) {
			r.UseDateReadAhead = true
			r.DateReadAheadBatches = 4
			r.DateReadAheadTTL = time.Second
		}},
		{"read_ahead_ttl_too_long", func(r *TiDBRequest) {
			r.UseDateReadAhead = true
			r.DateReadAheadBatches = 4
			r.DateReadAheadTTL = 11 * time.Second
		}},
		{"negative_explain_reuse", func(r *TiDBRequest) { r.ExplainReusePages = -1 }},
		{"one_explain_reuse", func(r *TiDBRequest) { r.ExplainReusePages = 1 }},
		{"excessive_explain_reuse", func(r *TiDBRequest) { r.ExplainReusePages = 33 }},
		{"negative_slow_scan", func(r *TiDBRequest) { r.SlowScanThreshold = -time.Millisecond }},
		{"excessive_slow_scan", func(r *TiDBRequest) { r.SlowScanThreshold = 2501 * time.Millisecond }},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			r, h := base()
			tc.mutate(&r)
			if err := tidbValidate(r, h); !errors.Is(err, ErrBudget) {
				t.Fatalf("expected ErrBudget for %s, got %v", tc.name, err)
			}
		})
	}
}

type throughputRow struct {
	id int64
	g  string
	dt string
}

type throughputFixture struct {
	t         *testing.T
	mu        sync.Mutex
	rows      []throughputRow
	dateIndex bool
	highID    int64
	tableID   int64
	indexID   int64
	trigger   int64
	inTx      bool

	// Counters
	checkPlanTotal int
	checkPlanInTx  int
	explainCount   int
	pageReadCount  int
	lockCount      int
	deleteCount    int
	commitCount    int
	rollbackCount  int
	scanLimits     []int64
	hookEvents     []string

	// Fault injection hooks
	onLock     func(batchNum int) error
	onDelete   func(batchNum int) error
	onExplain  func(n int) (overrideRows driver.Rows, err error)
	onPageRead func(n int) error
	onLockDate func(id int64, orig string) string
}

func newThroughputFixture(t *testing.T, dateIndex bool, rows []throughputRow) (*throughputFixture, *sql.Conn, TiDBPlan, Session) {
	t.Helper()
	var high int64
	for _, row := range rows {
		if row.id > high {
			high = row.id
		}
	}
	f := &throughputFixture{
		t:         t,
		rows:      append([]throughputRow(nil), rows...),
		dateIndex: dateIndex,
		highID:    high,
		tableID:   31,
		indexID:   7,
	}
	conn := newScriptConn(t, &mysqlScript{
		query: f.query,
		exec:  f.exec,
		begin: func() error {
			f.mu.Lock()
			f.inTx = true
			f.mu.Unlock()
			return nil
		},
		commit: func() error {
			f.mu.Lock()
			f.inTx = false
			f.commitCount++
			f.mu.Unlock()
			return nil
		},
		rollback: func() error {
			f.mu.Lock()
			f.inTx = false
			f.rollbackCount++
			f.mu.Unlock()
			return nil
		},
	})
	spec := groupSpec()
	spec.TimeColumn = "ts"
	spec.Target = tidbTestTarget
	spec.TiDBScan.GroupDatePrefix = true
	spec.TiDBScan.SampleFromHigh = true
	spec.TiDBScan.GroupReadTimeout = 5 * time.Second
	spec.TiDBScan.FirstPageReadTimeout = 5 * time.Second
	spec.TiDBScan.PrimaryReadTimeout = 5 * time.Second
	spec.TiDBScan.RequestsPerSec = 1000
	spec.TiDBScan.RowsPerSec = 100000
	spec.TiDBScan.PageRows = 5000

	e := TiDBEngine{CompactChecks: true}
	preview := TiDBPreview{
		HighReadTimeout:       3 * time.Second,
		AllowDateIndex:        dateIndex,
		ProbeHighGroup:        true,
		ProbeGroupDate:        true,
		ProbeFirstDate:        true,
		ProbeDateIndex:        dateIndex,
		FirstGroupReadTimeout: 8 * time.Second,
		VerifyISO:             func(context.Context, TiDBISOCheck) (bool, error) { return true, nil },
	}
	p, err := e.PlanWithPreview(context.Background(), conn, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, preview)
	if err != nil {
		t.Fatalf("PlanWithPreview failed: %v", err)
	}
	if p.UsesDateIndex() != dateIndex {
		t.Fatalf("expected dateIndex=%v, got %v (index=%s)", dateIndex, p.UsesDateIndex(), p.Index)
	}
	w, err := e.Acquire(context.Background(), conn, p.Spec.Target, "lease")
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	// Reset counters after planning & acquire.
	f.resetCounters()
	return f, conn, p, w
}

func (f *throughputFixture) resetCounters() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.checkPlanTotal = 0
	f.checkPlanInTx = 0
	f.explainCount = 0
	f.pageReadCount = 0
	f.lockCount = 0
	f.deleteCount = 0
	f.commitCount = 0
	f.rollbackCount = 0
	f.scanLimits = nil
	f.hookEvents = nil
}

func (f *throughputFixture) isAlive(id int64) (throughputRow, bool) {
	for _, r := range f.rows {
		if r.id == id {
			return r, true
		}
	}
	return throughputRow{}, false
}

func (f *throughputFixture) deleteIDs(ids []int64, cutoff string) int64 {
	del := make(map[int64]bool, len(ids))
	for _, id := range ids {
		del[id] = true
	}
	var kept []throughputRow
	var n int64
	for _, r := range f.rows {
		if del[r.id] && r.dt < cutoff {
			n++
			continue
		}
		kept = append(kept, r)
	}
	f.rows = kept
	return n
}

func (f *throughputFixture) query(q string, a []driver.NamedValue) (driver.Rows, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case q == tidbIdentitySQL+",@@global.tidb_mem_oom_action":
		f.checkPlanTotal++
		if f.inTx {
			f.checkPlanInTx++
		}
		return mysqlRows("cluster,user,schema,conn,zone,version,auto,quota,oom",
			[]driver.Value{TiDBClusterIdentity, "test@%", "app", int64(13), "+00:00", "8.0.11-TiDB-v8.1.0", int64(1), int64(100 << 20), "cancel"}), nil
	case q == tidbPhysicalSQL:
		return mysqlRows("engine,pk,id", []driver.Value{"InnoDB", "CLUSTERED", f.tableID}), nil
	case q == tidbDateCatalogSQL:
		return mysqlRows("engine,pk,id,visible,fk,trigger,ord",
			[]driver.Value{"InnoDB", "CLUSTERED", f.tableID, int64(1), int64(0), f.trigger, int64(1)}), nil
	case q == tidbSafetySQL:
		return mysqlRows("visible,fk,trigger", []driver.Value{int64(1), int64(0), f.trigger}), nil
	case q == "SELECT "+tidbDateOrdering:
		return mysqlRows("ord", []driver.Value{int64(1)}), nil
	case strings.HasPrefix(q, tidbColumnsSQL):
		return mysqlRows("name,type,coll,size,precision,extra,nullable,seq,prefix",
			[]driver.Value{"id", "bigint", "", int64(0), int64(0), "", "NO", int64(1), nil},
			[]driver.Value{"ts", "varchar(32)", "utf8mb4_bin", int64(128), int64(0), "", "YES", nil, nil}), nil
	case q == tidbGroupSQL:
		if f.dateIndex {
			return mysqlRows("index,id,seq,nonunique,type,order,visible,prefix,name,kind,collation,width,nullable,extra",
				[]driver.Value{"idx_dt", f.indexID, int64(1), int64(1), "BTREE", "A", "YES", nil, "ts", "varchar(32)", "utf8mb4_bin", int64(128), "YES", ""}), nil
		}
		return mysqlRows("index,id,seq,nonunique,type,order,visible,prefix,name,kind,collation,width,nullable,extra",
			[]driver.Value{"idx_g", f.indexID, int64(1), int64(1), "BTREE", "A", "YES", nil, "g", "varchar(32)", "utf8mb4_bin", int64(128), "NO", ""},
			[]driver.Value{"idx_g", f.indexID, int64(2), int64(1), "BTREE", "A", "YES", nil, "ts", "varchar(32)", "utf8mb4_bin", int64(128), "YES", ""}), nil
	case strings.Contains(q, "AS sample"):
		return mysqlRows("ts", []driver.Value{"2025-12-01"}), nil
	case strings.Contains(q, " DESC LIMIT 1"):
		if strings.Contains(q, "`id`, `g`") {
			g := ""
			if len(f.rows) > 0 {
				g = f.rows[len(f.rows)-1].g
			}
			return mysqlRows("id,g", []driver.Value{strconv.FormatInt(f.highID, 10), g}), nil
		}
		return mysqlRows("id", []driver.Value{strconv.FormatInt(f.highID, 10)}), nil
	case strings.HasPrefix(q, "EXPLAIN "):
		f.explainCount++
		if f.onExplain != nil {
			override, err := f.onExplain(f.explainCount)
			if override != nil || err != nil {
				return override, err
			}
		}
		return f.explainRows(q, a), nil
	case strings.HasSuffix(q, "FOR UPDATE"):
		f.lockCount++
		if f.onLock != nil {
			if err := f.onLock(f.lockCount); err != nil {
				return nil, err
			}
		}
		// Extract IDs from args (last arg is LIMIT, first arg may be group for grouped scan).
		var out [][]driver.Value
		for _, arg := range a[:len(a)-1] {
			id, ok := arg.Value.(int64)
			if !ok {
				continue
			}
			if row, exists := f.isAlive(id); exists {
				dt := row.dt
				if f.onLockDate != nil {
					dt = f.onLockDate(row.id, dt)
				}
				out = append(out, []driver.Value{strconv.FormatInt(row.id, 10), dt})
			}
		}
		return mysqlRows("id,ts", out...), nil
	case strings.Contains(q, "FORCE INDEX (`idx_g`)") || strings.Contains(q, "FORCE INDEX (`idx_dt`)"):
		return f.handleIndexQuery(q, a)
	default:
		f.t.Fatalf("unexpected SQL in throughputFixture: %s", q)
		return nil, nil
	}
}

func (f *throughputFixture) explainRows(q string, a []driver.NamedValue) driver.Rows {
	idxName := "idx_g"
	cols := "g, ts"
	if f.dateIndex {
		idxName = "idx_dt"
		cols = "ts"
	}
	access := "table:events, index:" + idxName + "(" + cols + ")"
	var rng string
	switch {
	case strings.Contains(q, "ORDER BY `g`, `ts` LIMIT 1") || strings.Contains(q, "ORDER BY `g` LIMIT 1"):
		if strings.Contains(q, "`g` > ?") {
			g := a[0].Value.(string)
			rng = "(" + strconv.Quote(g) + ",+inf]"
		} else if strings.Contains(q, "`g` <> ?") {
			g := a[1].Value.(string)
			rng = `["",` + strconv.Quote(g) + "), (" + strconv.Quote(g) + ",+inf]"
		} else {
			rng = `["",+inf]`
		}
	case f.dateIndex:
		floor := "-inf"
		cutoff := a[0].Value.(string)
		if strings.Contains(q, "`ts` >= ?") {
			floor = strconv.Quote(a[0].Value.(string))
			cutoff = a[1].Value.(string)
		}
		rng = "[" + floor + "," + strconv.Quote(cutoff) + ")"
	default:
		g := strconv.Quote(a[0].Value.(string))
		floor := "-inf"
		cutoff := a[1].Value.(string)
		if strings.Contains(q, "`ts` >= ?") {
			floor = strconv.Quote(a[1].Value.(string))
			cutoff = a[2].Value.(string)
		}
		rng = "[" + g + " " + floor + "," + g + " " + strconv.Quote(cutoff) + ")"
	}
	return mysqlRows("id,access object,operator info",
		[]driver.Value{"Limit_1", "", "offset:0, count:1"},
		[]driver.Value{"IndexRangeScan_2", access, "range:" + rng + ", keep order:true"})
}

func (f *throughputFixture) handleIndexQuery(q string, a []driver.NamedValue) (driver.Rows, error) {
	// Group seek queries (LIMIT 1 on group column).
	if strings.Contains(q, "ORDER BY `g`, `ts` LIMIT 1") || strings.Contains(q, "ORDER BY `g` LIMIT 1") {
		withDate := strings.Contains(q, "ORDER BY `g`, `ts` LIMIT 1")
		var matched *throughputRow
		for i := range f.rows {
			r := f.rows[i]
			if strings.Contains(q, "`g` > ?") && r.g <= a[0].Value.(string) {
				continue
			}
			if strings.Contains(q, "`g` <> ?") && r.g == a[1].Value.(string) {
				continue
			}
			if matched == nil || r.g < matched.g || (r.g == matched.g && r.dt < matched.dt) {
				cp := r
				matched = &cp
			}
		}
		if matched == nil {
			if withDate {
				return mysqlRows("g,ts"), nil
			}
			return mysqlRows("g"), nil
		}
		if withDate {
			return mysqlRows("g,ts", []driver.Value{matched.g, matched.dt}), nil
		}
		return mysqlRows("g", []driver.Value{matched.g}), nil
	}

	// Candidate page read.
	f.pageReadCount++
	limit := a[len(a)-1].Value.(int64)
	f.scanLimits = append(f.scanLimits, limit)
	if f.onPageRead != nil {
		if err := f.onPageRead(f.pageReadCount); err != nil {
			return nil, err
		}
	}
	var groupFilter string
	var hasGroup bool
	idx := 0
	if !f.dateIndex {
		hasGroup = true
		groupFilter = a[0].Value.(string)
		idx = 1
	}
	var lower string
	if strings.Contains(q, "`ts` >= ?") {
		lower = a[idx].Value.(string)
		idx++
	}
	cutoff := a[idx].Value.(string)
	high := a[idx+1].Value.(int64)

	var matched [][]driver.Value
	for _, r := range f.rows {
		if hasGroup && r.g != groupFilter {
			continue
		}
		if lower != "" && r.dt < lower {
			continue
		}
		if r.dt >= cutoff || r.id > high {
			continue
		}
		matched = append(matched, []driver.Value{r.dt, strconv.FormatInt(r.id, 10)})
		if int64(len(matched)) >= limit {
			break
		}
	}
	return mysqlRows("ts,id", matched...), nil
}

func (f *throughputFixture) exec(q string, a []driver.NamedValue) (driver.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.inTx || !strings.HasPrefix(q, "DELETE ") {
		f.t.Fatalf("unexpected exec outside tx: %s", q)
	}
	f.deleteCount++
	if f.onDelete != nil {
		if err := f.onDelete(f.deleteCount); err != nil {
			return nil, err
		}
	}
	cutoff := a[0].Value.(string)
	var ids []int64
	for _, arg := range a[1 : len(a)-1] {
		if id, ok := arg.Value.(int64); ok {
			ids = append(ids, id)
		}
	}
	n := f.deleteIDs(ids, cutoff)
	return driver.RowsAffected(n), nil
}

func (f *throughputFixture) standardHooks() TiDBHooks {
	return TiDBHooks{
		BeforeBatch: func(_ context.Context, b Batch) error {
			f.mu.Lock()
			f.hookEvents = append(f.hookEvents, fmt.Sprintf("before_batch:%d", b.Number))
			f.mu.Unlock()
			return nil
		},
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			f.mu.Lock()
			f.hookEvents = append(f.hookEvents, fmt.Sprintf("before_stmt:%d", b.Number))
			f.mu.Unlock()
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		BeforeCommit: func(_ context.Context, b Batch) error {
			f.mu.Lock()
			f.hookEvents = append(f.hookEvents, fmt.Sprintf("before_commit:%d", b.Number))
			f.mu.Unlock()
			return nil
		},
		AfterCommit: func(_ context.Context, r Receipt) error {
			f.mu.Lock()
			f.hookEvents = append(f.hookEvents, fmt.Sprintf("after_commit:%d", r.Number))
			f.mu.Unlock()
			return nil
		},
	}
}

func TestTiDBPeriodicPlanRecheckOutsideTx(t *testing.T) {
	makeRows := func(n int) []throughputRow {
		rows := make([]throughputRow, 0, n+1)
		for i := 1; i <= n; i++ {
			rows = append(rows, throughputRow{id: int64(i), g: "g1", dt: "2025-12-01"})
		}
		rows = append(rows, throughputRow{id: int64(n + 1), g: "g1", dt: "2026-01-02"}) // retained
		return rows
	}

	t.Run("periodic_batches_and_never_in_tx", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(12))
		req := TiDBRequest{
			Plan:                         p,
			Binding:                      Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:                       w,
			Window:                       Window{Unlimited: true},
			Remaining:                    Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:                   1,
			UseFreshGroupReadTimeout:     true,
			UseContinuedGroupReadTimeout: true,
			CombineDateChecks:            true,
			PlanRecheckInterval:          10 * time.Second,
			PlanRecheckBatches:           3,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, f.standardHooks())
		if err != nil {
			t.Fatal(err)
		}
		tr := runner.(*tidbRun)
		now := time.Now()
		tr.clock = func() time.Time { return now }

		out, err := runner.Run(context.Background())
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 12 {
			t.Fatalf("unexpected result: out=%+v err=%v", out, err)
		}
		if f.checkPlanInTx != 0 {
			t.Fatalf("checkPlan executed %d times inside row-lock tx; want 0", f.checkPlanInTx)
		}
		// Expect: 1 (NewRun) + 1 (before batch 1) + 1 (before batch 4, after 3 batches) + 1 (scanOnly end-of-group) + 1 (exhaustion recheck) = 5.
		if f.checkPlanTotal != 5 {
			t.Fatalf("expected 5 total checkPlan calls (NewRun + batch 1 + batch 4 + scanOnly + exhaustion), got %d", f.checkPlanTotal)
		}
		if f.lockCount != 6 || f.deleteCount != 6 || f.commitCount != 6 {
			t.Fatalf("expected 6 locks/deletes/commits, got lock=%d del=%d commit=%d", f.lockCount, f.deleteCount, f.commitCount)
		}
		// Verify all 4 hooks ran for every batch (6 write batches + 1 scanOnly group-end checkpoint = 7).
		if len(f.hookEvents) != 7*4 {
			t.Fatalf("expected %d hook events, got %d: %v", 7*4, len(f.hookEvents), f.hookEvents)
		}
		// Verify retained row untouched.
		if len(f.rows) != 1 || f.rows[0].id != 13 {
			t.Fatalf("unexpected remaining rows: %+v", f.rows)
		}
	})

	t.Run("periodic_time_interval_triggers_recheck", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(6))
		req := TiDBRequest{
			Plan:                         p,
			Binding:                      Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:                       w,
			Window:                       Window{Unlimited: true},
			Remaining:                    Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:                   1,
			UseFreshGroupReadTimeout:     true,
			UseContinuedGroupReadTimeout: true,
			PlanRecheckInterval:          5 * time.Second,
			PlanRecheckBatches:           50,
		}
		now := time.Now()
		hooks := f.standardHooks()
		origAfter := hooks.AfterCommit
		hooks.AfterCommit = func(ctx context.Context, r Receipt) error {
			if r.Number == 2 {
				now = now.Add(5 * time.Second)
			}
			return origAfter(ctx, r)
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, hooks)
		if err != nil {
			t.Fatal(err)
		}
		runner.(*tidbRun).clock = func() time.Time { return now }

		out, err := runner.Run(context.Background())
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 6 {
			t.Fatalf("unexpected result: out=%+v err=%v", out, err)
		}
		if f.checkPlanInTx != 0 {
			t.Fatalf("checkPlan ran in tx: %d", f.checkPlanInTx)
		}
		// 1 (NewRun) + 1 (batch 1) + 1 (batch 3 after +5s) + 1 (scanOnly) + 1 (exhaustion) = 5.
		if f.checkPlanTotal != 5 {
			t.Fatalf("expected 5 checkPlan calls with interval trigger, got %d", f.checkPlanTotal)
		}
	})

	t.Run("legacy_mode_keeps_per_batch_in_tx_checkPlan", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(6))
		req := TiDBRequest{
			Plan:       p,
			Binding:    Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:     w,
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber: 1,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, f.standardHooks())
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if err != nil || out.ConfirmedRows != 6 {
			t.Fatalf("legacy run failed: out=%+v err=%v", out, err)
		}
		if f.checkPlanInTx != 3 {
			t.Fatalf("legacy mode expected 3 in-tx checkPlan calls (1 per write batch), got %d", f.checkPlanInTx)
		}
	})

	t.Run("row_level_date_verification_preserved_when_checkPlan_skipped", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(6))
		hooks := f.standardHooks()
		origBefore := hooks.BeforeBatch
		// Simulate a concurrent UPDATE moving row 3 to a future date after candidate SELECT and before FOR UPDATE on batch 2 (where checkPlan is skipped).
		hooks.BeforeBatch = func(ctx context.Context, b Batch) error {
			if b.Number == 2 {
				f.mu.Lock()
				for i := range f.rows {
					if f.rows[i].id == 3 {
						f.rows[i].dt = "2026-02-01"
					}
				}
				f.mu.Unlock()
			}
			return origBefore(ctx, b)
		}
		req := TiDBRequest{
			Plan:                p,
			Binding:             Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:              w,
			Window:              Window{Unlimited: true},
			Remaining:           Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:          1,
			PlanRecheckInterval: 10 * time.Second,
			PlanRecheckBatches:  20,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if err != nil || out.ConfirmedRows != 5 {
			t.Fatalf("expected 5 confirmed rows (skipping moved row 3), got out=%+v err=%v", out, err)
		}
		if _, alive := f.isAlive(3); !alive {
			t.Fatal("row 3 with moved future date was erroneously deleted")
		}
		if f.checkPlanInTx != 0 {
			t.Fatalf("checkPlan ran in tx: %d", f.checkPlanInTx)
		}
	})

	t.Run("invalid_iso_date_rejected_under_lock_when_checkPlan_skipped", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(6))
		f.onLockDate = func(id int64, orig string) string {
			if id == 3 {
				return "2025-02-30"
			}
			return orig
		}
		req := TiDBRequest{
			Plan:                p,
			Binding:             Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:              w,
			Window:              Window{Unlimited: true},
			Remaining:           Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:          1,
			PlanRecheckInterval: 10 * time.Second,
			PlanRecheckBatches:  20,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, f.standardHooks())
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if !errors.Is(err, ErrTiDBISODate) || out.ConfirmedRows != 2 || f.deleteCount != 1 {
			t.Fatalf("expected ErrTiDBISODate on batch 2, got out=%+v err=%v deletes=%d", out, err, f.deleteCount)
		}
	})
}

func TestTiDBPeriodicPlanRecheckDDLAndError8028(t *testing.T) {
	makeRows := func(n int) []throughputRow {
		rows := make([]throughputRow, 0, n)
		for i := 1; i <= n; i++ {
			rows = append(rows, throughputRow{id: int64(i), g: "g1", dt: "2025-12-01"})
		}
		return rows
	}

	t.Run("8028_in_lock_with_table_drift_aborts_immediately", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(6))
		releases := 0
		f.onLock = func(n int) error {
			if n == 2 {
				f.tableID = 99 // simulate TRUNCATE/recreate DDL
				return &mysql.MySQLError{Number: 8028, Message: "Information schema is changed"}
			}
			return nil
		}
		hooks := f.standardHooks()
		hooks.ReleaseLockWait = func(_ context.Context, _ Batch, diag BatchDiagnostic) error {
			releases++
			if diag.ErrorNumber != 8028 || diag.Registered {
				t.Errorf("unexpected diag: %+v", diag)
			}
			return nil
		}
		req := TiDBRequest{
			Plan:                p,
			Binding:             Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:              w,
			Window:              Window{Unlimited: true},
			Remaining:           Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:          1,
			PlanRecheckInterval: 10 * time.Second,
			PlanRecheckBatches:  20,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if !errors.Is(err, ErrIdentity) {
			t.Fatalf("expected ErrIdentity after 8028 + table_id drift, got out=%+v err=%v", out, err)
		}
		if releases != 1 || out.ConfirmedRows != 2 || f.deleteCount != 1 || f.lockCount != 2 {
			t.Fatalf("unexpected state: releases=%d confirmed=%d deletes=%d locks=%d", releases, out.ConfirmedRows, f.deleteCount, f.lockCount)
		}
	})

	t.Run("8028_in_delete_with_trigger_drift_settles_and_aborts", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(6))
		releases := 0
		f.onDelete = func(n int) error {
			if n == 2 {
				f.trigger = 1 // DDL added DELETE trigger
				return &mysql.MySQLError{Number: 8028, Message: "Information schema is changed"}
			}
			return nil
		}
		hooks := f.standardHooks()
		hooks.ReleaseLockWait = func(_ context.Context, _ Batch, diag BatchDiagnostic) error {
			releases++
			if diag.ErrorNumber != 8028 || !diag.Registered {
				t.Errorf("unexpected diag: %+v", diag)
			}
			return nil
		}
		req := TiDBRequest{
			Plan:                p,
			Binding:             Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:              w,
			Window:              Window{Unlimited: true},
			Remaining:           Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:          1,
			PlanRecheckInterval: 10 * time.Second,
			PlanRecheckBatches:  20,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure after 8028 + trigger drift, got out=%+v err=%v", out, err)
		}
		if releases != 1 || out.Effect != RolledBack || out.Ack != Durable || out.ConfirmedRows != 2 {
			t.Fatalf("unexpected settlement state: out=%+v releases=%d", out, releases)
		}
	})

	t.Run("8028_benign_refresh_rechecks_and_recovers", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(6))
		releases := 0
		f.onLock = func(n int) error {
			if n == 2 {
				return &mysql.MySQLError{Number: 8028, Message: "Information schema is changed"}
			}
			return nil
		}
		hooks := f.standardHooks()
		hooks.ReleaseLockWait = func(_ context.Context, _ Batch, _ BatchDiagnostic) error {
			releases++
			return nil
		}
		req := TiDBRequest{
			Plan:                         p,
			Binding:                      Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:                       w,
			Window:                       Window{Unlimited: true},
			Remaining:                    Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:                   1,
			UseFreshGroupReadTimeout:     true,
			UseContinuedGroupReadTimeout: true,
			UseDateReadAhead:             true,
			DateReadAheadBatches:         4,
			ExplainReusePages:            16,
			PlanRecheckInterval:          10 * time.Second,
			PlanRecheckBatches:           20,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, hooks)
		if err != nil {
			t.Fatal(err)
		}
		runner.(*tidbRun).lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 6 {
			t.Fatalf("expected clean recovery after benign 8028, got out=%+v err=%v", out, err)
		}
		if releases != 1 {
			t.Fatalf("expected 1 release, got %d", releases)
		}
		// Forced recheck must have run outside tx on the 8028!
		if f.checkPlanInTx != 0 || f.checkPlanTotal < 4 {
			t.Fatalf("unexpected checkPlan counts: total=%d inTx=%d", f.checkPlanTotal, f.checkPlanInTx)
		}
	})

	t.Run("8028_in_read_with_skipped_explain_forces_recheck", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(10))
		f.onPageRead = func(n int) error {
			if n == 3 {
				f.indexID = 99 // index dropped/recreated
				return &mysql.MySQLError{Number: 8028, Message: "Information schema is changed"}
			}
			return nil
		}
		req := TiDBRequest{
			Plan:                p,
			Binding:             Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:              w,
			Window:              Window{Unlimited: true},
			Remaining:           Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:          1,
			ExplainReusePages:   16,
			PlanRecheckInterval: 10 * time.Second,
			PlanRecheckBatches:  20,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, f.standardHooks())
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if !errors.Is(err, ErrStructure) || out.ConfirmedRows != 4 {
			t.Fatalf("expected ErrStructure after read 8028 + index drift, got out=%+v err=%v", out, err)
		}
	})

	t.Run("periodic_recheck_catches_silent_schema_drift", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(8))
		hooks := f.standardHooks()
		origAfter := hooks.AfterCommit
		hooks.AfterCommit = func(ctx context.Context, r Receipt) error {
			if r.Number == 2 {
				f.mu.Lock()
				f.indexID = 42 // silent index replacement
				f.mu.Unlock()
			}
			return origAfter(ctx, r)
		}
		req := TiDBRequest{
			Plan:                p,
			Binding:             Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:              w,
			Window:              Window{Unlimited: true},
			Remaining:           Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:          1,
			PlanRecheckInterval: 10 * time.Second,
			PlanRecheckBatches:  2,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if !errors.Is(err, ErrStructure) || out.Phase != "structure" || out.Effect != NoWrite || out.ConfirmedRows != 4 {
			t.Fatalf("expected silent drift caught at batch 3 pre-tx check, got out=%+v err=%v", out, err)
		}
		if f.lockCount != 2 || f.deleteCount != 2 {
			t.Fatalf("batch 3 should never lock/delete after drift: lock=%d del=%d", f.lockCount, f.deleteCount)
		}
	})

	t.Run("1205_lock_wait_forces_recheck_and_re_explains_on_retry", func(t *testing.T) {
		f, conn, p, w := newThroughputFixture(t, false, makeRows(8))
		releases := 0
		f.onLock = func(n int) error {
			if n == 2 {
				return &mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"}
			}
			return nil
		}
		hooks := f.standardHooks()
		hooks.ReleaseLockWait = func(_ context.Context, _ Batch, _ BatchDiagnostic) error {
			releases++
			return nil
		}
		req := TiDBRequest{
			Plan:                p,
			Binding:             Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
			Writer:              w,
			Window:              Window{Unlimited: true},
			Remaining:           Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:          1,
			ExplainReusePages:   16,
			PlanRecheckInterval: 10 * time.Second,
			PlanRecheckBatches:  20,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, hooks)
		if err != nil {
			t.Fatal(err)
		}
		runner.(*tidbRun).lockWait.backoffBase = time.Millisecond
		out, err := runner.Run(context.Background())
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 8 {
			t.Fatalf("expected recovery after 1205, got out=%+v err=%v", out, err)
		}
		if releases != 1 || f.checkPlanInTx != 0 {
			t.Fatalf("releases=%d checkPlanInTx=%d", releases, f.checkPlanInTx)
		}
		// Must have run checkPlan again before retrying batch 2:
		// 1 (NewRun) + 1 (batch 1) + 1 (retry batch 2 after 1205) + 1 (scanOnly) + 1 (exhaustion) = 5.
		if f.checkPlanTotal != 5 {
			t.Fatalf("expected 5 checkPlan calls including forced recheck after 1205, got %d", f.checkPlanTotal)
		}
	})
}

func TestTiDBExpandedDateReadAhead(t *testing.T) {
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"g", "ts"}
	p.GroupColumns = []TiDBGroupColumn{
		{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}},
		{Column: p.Time},
	}
	p.HighKey = [][]byte{[]byte("100")}
	p.Spec.TiDBScan.PageRows = 5000
	p.Spec.TiDBScan.RowsPerSec = 10000
	row := func(n int, day string) Cursor {
		v := tidbPosition{ordinal: 1, id: []byte(strconv.Itoa(n))}
		v.fields[0] = sql.NullString{String: "g", Valid: true}
		v.fields[1] = sql.NullString{String: day, Valid: true}
		return v.cursor()
	}
	const day = "2025-12-01"
	now := time.Now()
	receipt := func(n, id int) Cursor {
		c := row(id, day)
		c.Number, c.Confirmed, c.Version, c.RunID, c.Digest = n, int64(2*n), p.Version, "unit", p.Digest
		return c
	}

	t.Run("cap_and_ttl", func(t *testing.T) {
		quota := int64(100)
		r := &tidbRun{
			plan:             p,
			dateAhead:        &tidbDateAhead{},
			dateAheadBatches: 8,
			dateAheadTTL:     6 * time.Second,
			limiter:          newTiDBLimiter(p.Spec.TiDBScan, 5*time.Second, nil),
			mysqlRun: &mysqlRun{req: MySQLRequest{
				Plan: p.Plan, Binding: Binding{RunID: "unit"},
				Remaining: Limits{BatchSize: 2, Rows: &quota, RowsPerSec: 3000},
			}},
		}
		first := []Cursor{row(1, day), row(2, day)}
		r.trackDatePage(nil, first, 2, now)
		cur := receipt(1, 2)
		// Still valid at +5s (legacy 2s would have expired).
		if n, tail := r.dateReadSize(&cur, 2, now.Add(5*time.Second)); n != 16 || len(tail) != 0 {
			t.Fatalf("expected 8x=16 rows at +5s, got n=%d tail=%d", n, len(tail))
		}
		// Expired at +6s.
		r.trackDatePage(nil, first, 2, now)
		if n, tail := r.dateReadSize(&cur, 2, now.Add(6*time.Second)); n != 2 || len(tail) != 0 {
			t.Fatalf("expected expiry at +6s, got n=%d tail=%d", n, len(tail))
		}
		// Respects 4x cap.
		r.dateAheadBatches = 4
		r.trackDatePage(nil, first, 2, now)
		if n, _ := r.dateReadSize(&cur, 2, now); n != 8 {
			t.Fatalf("expected 4x=8 rows, got %d", n)
		}
		// Respects remaining rows cap rounded down to complete batches.
		*r.req.Remaining.Rows = 7 // left = 7 - 2 = 5 -> 4 rows (2 complete batches)
		r.trackDatePage(nil, first, 2, now)
		if n, _ := r.dateReadSize(&cur, 2, now); n != 4 {
			t.Fatalf("expected 4 rows capped by remaining=5, got %d", n)
		}
	})

	t.Run("partial_date_boundary_retains_same_day_prefix_only", func(t *testing.T) {
		quota := int64(100)
		r := &tidbRun{
			plan:             p,
			dateAhead:        &tidbDateAhead{},
			dateAheadBatches: 8,
			dateAheadTTL:     6 * time.Second,
			limiter:          newTiDBLimiter(p.Spec.TiDBScan, 5*time.Second, nil),
			mysqlRun: &mysqlRun{req: MySQLRequest{
				Plan: p.Plan, Binding: Binding{RunID: "unit"},
				Remaining: Limits{BatchSize: 2, Rows: &quota, RowsPerSec: 3000},
			}},
		}
		prev := receipt(1, 2)
		// 4 batches: batches 1..3 on 2025-12-01, batch 4 crosses to 2025-12-02.
		page := []Cursor{
			row(3, day), row(4, day),
			row(5, day), row(6, day),
			row(7, day), row(8, day),
			row(9, day), row(10, "2025-12-02"),
		}
		r.trackDatePage(&prev, page, 2, now)
		cur := receipt(2, 4)
		n, tail := r.dateReadSize(&cur, 2, now.Add(time.Second))
		if n != 2 || len(tail) != 4 {
			t.Fatalf("expected 2 complete same-day extra batches (4 rows), got n=%d len=%d", n, len(tail))
		}
		if string(tail[0].Key[5]) != "5" || string(tail[3].Key[5]) != "8" {
			t.Fatalf("unexpected retained tail handles: %q..%q", tail[0].Key[5], tail[3].Key[5])
		}
	})

	for _, dateIndex := range []bool{false, true} {
		mode := "grouped"
		if dateIndex {
			mode = "time_index"
		}
		t.Run("end_to_end_"+mode, func(t *testing.T) {
			rows := make([]throughputRow, 0, 20)
			for i := 1; i <= 20; i++ {
				rows = append(rows, throughputRow{id: int64(i), g: "g1", dt: day})
			}
			f, conn, plan, w := newThroughputFixture(t, dateIndex, rows)
			req := TiDBRequest{
				Plan:                             plan,
				Binding:                          Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: plan.Digest},
				Writer:                           w,
				Window:                           Window{Unlimited: true},
				Remaining:                        Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
				NextNumber:                       1,
				UseFreshGroupReadTimeout:         true,
				UseContinuedGroupReadTimeout:     !dateIndex,
				UseContinuedDateIndexReadTimeout: dateIndex,
				UseDateReadAhead:                 true,
				DateReadAheadBatches:             8,
				DateReadAheadTTL:                 6 * time.Second,
				ExplainReusePages:                16,
				PlanRecheckInterval:              10 * time.Second,
				PlanRecheckBatches:               20,
				SlowScanThreshold:                time.Second,
			}
			runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, f.standardHooks())
			if err != nil {
				t.Fatal(err)
			}
			out, err := runner.Run(context.Background())
			if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 20 {
				t.Fatalf("run failed: out=%+v err=%v", out, err)
			}
			// Batch 1 reads 2; Batch 2 reads 16 (serving batches 2..9 = 8 batches!); Batch 10 reads 16 (gets 2); Batch 11 reads 16 (gets 0).
			// Total candidate reads = 4 (instead of 11 without read-ahead)!
			if f.pageReadCount != 4 {
				t.Fatalf("expected 4 candidate SQL reads with 8x read-ahead, got %d (limits=%v)", f.pageReadCount, f.scanLimits)
			}
			if len(f.scanLimits) < 2 || f.scanLimits[0] != 2 || f.scanLimits[1] != 16 {
				t.Fatalf("expected scan limits [2, 16, ...], got %v", f.scanLimits)
			}
			if f.lockCount != 10 || f.deleteCount != 10 || f.commitCount != 10 {
				t.Fatalf("every batch must still lock/delete/commit: lock=%d del=%d commit=%d", f.lockCount, f.deleteCount, f.commitCount)
			}
			if f.checkPlanInTx != 0 {
				t.Fatalf("checkPlan ran in tx %d times", f.checkPlanInTx)
			}
		})
	}

	t.Run("resumed_run_supports_expanded_read_ahead", func(t *testing.T) {
		rows := make([]throughputRow, 0, 20)
		for i := 1; i <= 20; i++ {
			rows = append(rows, throughputRow{id: int64(i), g: "g1", dt: day})
		}
		f, conn, plan, w := newThroughputFixture(t, false, rows)
		// Simulate resuming after batch 1 (ids 1..2 already deleted).
		f.rows = f.rows[2:]
		resumePos := tidbPosition{ordinal: 1, id: []byte("2")}
		resumePos.fields[0] = sql.NullString{String: "g1", Valid: true}
		resumePos.fields[1] = sql.NullString{String: day, Valid: true}
		resumeCur := resumePos.cursor()
		resumeCur.Version, resumeCur.RunID, resumeCur.Digest = plan.Version, "r", plan.Digest
		resumeCur.Number, resumeCur.Confirmed = 1, 2
		req := TiDBRequest{
			Plan:                 plan,
			Binding:              Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: plan.Digest},
			Writer:               w,
			Window:               Window{Unlimited: true},
			Remaining:            Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			Resume:               &resumeCur,
			NextNumber:           2,
			Confirmed:            2,
			UseDateReadAhead:     true,
			DateReadAheadBatches: 8,
			DateReadAheadTTL:     6 * time.Second,
			ExplainReusePages:    16,
			PlanRecheckInterval:  10 * time.Second,
			PlanRecheckBatches:   20,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, f.standardHooks())
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 20 {
			t.Fatalf("resumed run failed: out=%+v err=%v", out, err)
		}
		// Batch 2 reads 2 (cold after resume), batch 3 reads 16 (serves batches 3..10 = 16 rows), batch 11 reads 16 -> 0.
		if f.pageReadCount != 3 || len(f.scanLimits) < 2 || f.scanLimits[0] != 2 || f.scanLimits[1] != 16 {
			t.Fatalf("expected resumed expanded read-ahead [2, 16, 16], got count=%d limits=%v", f.pageReadCount, f.scanLimits)
		}
	})
}

func TestTiDBExplainReuse(t *testing.T) {
	// 2 groups: g1 has 12 rows (6 batches of 2), g2 has 6 rows (3 batches of 2).
	var rows []throughputRow
	for i := 1; i <= 12; i++ {
		rows = append(rows, throughputRow{id: int64(i), g: "g1", dt: fmt.Sprintf("2025-12-%02d", i)})
	}
	for i := 13; i <= 18; i++ {
		rows = append(rows, throughputRow{id: int64(i), g: "g2", dt: fmt.Sprintf("2025-12-%02d", i-12)})
	}

	t.Run("reuses_same_group_and_rechecks_every_K_and_group_change", func(t *testing.T) {
		f, conn, plan, w := newThroughputFixture(t, false, rows)
		req := TiDBRequest{
			Plan:              plan,
			Binding:           Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: plan.Digest},
			Writer:            w,
			Window:            Window{Unlimited: true},
			Remaining:         Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:        1,
			ExplainReusePages: 3,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, f.standardHooks())
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 18 {
			t.Fatalf("run failed: out=%+v err=%v", out, err)
		}
		// Without ExplainReusePages: 3 group seeks + 7 g1 pages + 4 g2 pages = 14 EXPLAINs.
		// With ExplainReusePages=3:
		//   g1: seek(1) + page1(pos.id==nil -> explain) + page2(first cont -> explain, uses=1)
		//       + page3(skip, uses=2) + page4(skip, uses=3) + page5(re-verify! uses=1)
		//       + page6(skip, uses=2) + page7 empty(skip, uses=3) => 3 page explains (saved 4!)
		//   g2: seek(1) + page1(pos.id==nil -> explain) + page2(first cont -> explain, uses=1)
		//       + page3(skip, uses=2) + page4 empty(skip, uses=3) => 2 page explains (saved 2!)
		//   end seek(1)
		// Total EXPLAINs = 3 seeks + 3 (g1) + 2 (g2) = 8 (down from 14).
		if f.explainCount != 8 {
			t.Fatalf("expected 8 EXPLAIN calls with ExplainReusePages=3, got %d (pageReads=%d)", f.explainCount, f.pageReadCount)
		}
	})

	t.Run("fails_closed_when_periodic_explain_sees_bad_plan", func(t *testing.T) {
		f, conn, plan, w := newThroughputFixture(t, false, rows)
		// On the 4th EXPLAIN (g1 periodic re-verification at page 5), TiDB switches to TopN!
		f.onExplain = func(n int) (driver.Rows, error) {
			if n == 4 {
				return mysqlRows("id,access object,operator info",
					[]driver.Value{"TopN_1", "", "offset:0, count:2"},
					[]driver.Value{"IndexRangeScan_2", "table:events, index:idx_g(g, ts)", "range:[\"g1\" \"2025-12-08\",\"g1\" \"2026-01-02\"), keep order:true"}), nil
			}
			return nil, nil
		}
		req := TiDBRequest{
			Plan:              plan,
			Binding:           Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: plan.Digest},
			Writer:            w,
			Window:            Window{Unlimited: true},
			Remaining:         Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:        1,
			ExplainReusePages: 3,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, f.standardHooks())
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if !errors.Is(err, errTiDBIndexPlan) || out.ConfirmedRows != 8 {
			t.Fatalf("expected errTiDBIndexPlan at periodic EXPLAIN recheck (after 4 batches=8 rows), got out=%+v err=%v", out, err)
		}
	})

	t.Run("legacy_mode_explains_every_page", func(t *testing.T) {
		f, conn, plan, w := newThroughputFixture(t, false, rows)
		req := TiDBRequest{
			Plan:       plan,
			Binding:    Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: plan.Digest},
			Writer:     w,
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber: 1,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, f.standardHooks())
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(context.Background())
		if err != nil || out.ConfirmedRows != 18 {
			t.Fatalf("legacy run failed: out=%+v err=%v", out, err)
		}
		if f.explainCount != 14 {
			t.Fatalf("legacy mode expected 14 EXPLAIN calls, got %d", f.explainCount)
		}
	})

	t.Run("re_explains_on_time_expiry", func(t *testing.T) {
		var singleGroup []throughputRow
		for i := 1; i <= 10; i++ {
			singleGroup = append(singleGroup, throughputRow{id: int64(i), g: "g1", dt: fmt.Sprintf("2025-12-%02d", i)})
		}
		f, conn, plan, w := newThroughputFixture(t, false, singleGroup)
		now := time.Now()
		hooks := f.standardHooks()
		origAfter := hooks.AfterCommit
		hooks.AfterCommit = func(ctx context.Context, r Receipt) error {
			if r.Number == 3 {
				now = now.Add(tidbDefaultExplainReuseInterval)
			}
			return origAfter(ctx, r)
		}
		req := TiDBRequest{
			Plan:              plan,
			Binding:           Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: plan.Digest},
			Writer:            w,
			Window:            Window{Unlimited: true},
			Remaining:         Limits{BatchSize: 2, RowsPerSec: 10000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber:        1,
			ExplainReusePages: 32,
		}
		runner, err := (TiDBEngine{CompactChecks: true}).NewRun(context.Background(), conn, req, hooks)
		if err != nil {
			t.Fatal(err)
		}
		runner.(*tidbRun).clock = func() time.Time { return now }
		out, err := runner.Run(context.Background())
		if err != nil || out.ConfirmedRows != 10 {
			t.Fatalf("run failed: out=%+v err=%v", out, err)
		}
		// 2 seeks + page1(pos.id==nil) + page2(first cont) + page4(after +10s clock jump!) = 5 EXPLAINs
		// (without clock jump it would be 4).
		if f.explainCount != 5 {
			t.Fatalf("expected 5 EXPLAIN calls (including time-expiry re-verify), got %d", f.explainCount)
		}
	})
}

func TestTiDBSlowScanThresholdLimiter(t *testing.T) {
	cfg := groupSpec().TiDBScan
	cfg.RowsPerSec = 10000
	cfg.RequestsPerSec = 50

	t.Run("healthy_prefetch_not_falsely_penalized", func(t *testing.T) {
		l := newTiDBLimiter(cfg, 5*time.Second, nil)
		l.setSlowThreshold(time.Second)
		now := time.Now()
		// 4000-row prefetch taking 400ms over tombstones: must NOT penalize!
		l.account(now, 400*time.Millisecond, 4000, false, nil)
		if l.penalty != 1 {
			t.Fatalf("expected penalty=1 for healthy 400ms prefetch, got %d", l.penalty)
		}
		if l.next.Sub(now) != 400*time.Millisecond {
			t.Fatalf("expected normal 400ms row-rate spacing, got %v", l.next.Sub(now))
		}
		// Genuine slow scan (>= 1000ms): must engage backoff!
		l.account(now, 1000*time.Millisecond, 4000, false, nil)
		if l.penalty != 2 {
			t.Fatalf("expected penalty=2 on 1000ms slow scan, got %d", l.penalty)
		}
		// Another genuine slow scan: penalty doubles to 4!
		l.account(now, 1200*time.Millisecond, 500, false, nil)
		if l.penalty != 4 {
			t.Fatalf("expected penalty=4 on repeated slow scan, got %d", l.penalty)
		}
		// Timeout: penalty doubles to 8 and increments Timeouts!
		l.account(now, 5*time.Second, 0, false, context.DeadlineExceeded)
		if l.penalty != 8 || l.stats.Timeouts != 1 {
			t.Fatalf("expected penalty=8 and timeouts=1, got penalty=%d timeouts=%d", l.penalty, l.stats.Timeouts)
		}
		// Recovery when pressure lifts (300ms < 500ms = slow/2): penalty decrements!
		l.account(now, 300*time.Millisecond, 500, false, nil)
		if l.penalty != 7 {
			t.Fatalf("expected penalty to recover to 7 on 300ms scan, got %d", l.penalty)
		}
	})

	t.Run("explain_remains_protected_at_500ms", func(t *testing.T) {
		l := newTiDBLimiter(cfg, 5*time.Second, nil)
		l.setSlowThreshold(time.Second)
		now := time.Now()
		l.account(now, 100*time.Millisecond, 0, true, nil)
		if l.penalty != 1 {
			t.Fatalf("expected penalty=1 on 100ms EXPLAIN, got %d", l.penalty)
		}
		l.account(now, 500*time.Millisecond, 0, true, nil)
		if l.penalty != 2 {
			t.Fatalf("expected penalty=2 on 500ms slow EXPLAIN, got %d", l.penalty)
		}
	})

	t.Run("statement_half_cap_still_enforced", func(t *testing.T) {
		l := newTiDBLimiter(cfg, time.Second, nil)
		l.setSlowThreshold(2 * time.Second) // capped to statement/2 = 500ms
		now := time.Now()
		l.account(now, 499*time.Millisecond, 500, false, nil)
		if l.penalty != 1 {
			t.Fatalf("expected penalty=1 at 499ms, got %d", l.penalty)
		}
		l.account(now, 500*time.Millisecond, 500, false, nil)
		if l.penalty != 2 {
			t.Fatalf("expected penalty=2 at statement/2=500ms, got %d", l.penalty)
		}
	})
}
