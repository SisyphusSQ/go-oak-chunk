package periodic

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	driver "github.com/go-sql-driver/mysql"
)

// Start our own local, disposable TiDB. Never accept a server address or DSN.
func isolatedTiDB(t *testing.T) (*sql.Conn, *sql.DB) {
	t.Helper()
	return startIsolatedTiDB(t, false)
}

func startIsolatedTiDB(t *testing.T, clusterViews bool) (*sql.Conn, *sql.DB) {
	t.Helper()
	binary := os.Getenv("GOC_TEST_TIDB_BINARY")
	if binary == "" {
		t.Skip("set GOC_TEST_TIDB_BINARY to a local tidb-server binary")
	}
	dir, err := os.MkdirTemp("/tmp", "goc-tidb-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	socket := filepath.Join(dir, "test.sock")
	args := []string{"--store=unistore", "--host=127.0.0.1", "--status-host=127.0.0.1", fmt.Sprintf("-P=%d", port), "--socket=" + socket, "--path=" + filepath.Join(dir, "data"), "--temp-dir=" + filepath.Join(dir, "temp"), "--metrics-interval=0", "-L", "error"}
	if clusterViews {
		// CLUSTER_PROCESSLIST and CLUSTER_TIDB_TRX need a reachable status server.
		status, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			listener.Close()
			t.Fatal(err)
		}
		args = append(args, "--advertise-address=127.0.0.1", fmt.Sprintf("--status=%d", status.Addr().(*net.TCPAddr).Port))
		status.Close()
	} else {
		args = append(args, "--report-status=false")
	}
	listener.Close()
	cmd := exec.Command(binary, args...)
	cmd.Dir = dir
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Signal(os.Interrupt); _ = cmd.Wait() })
	cfg := driver.NewConfig()
	cfg.Net, cfg.Addr, cfg.User, cfg.DBName = "unix", socket, "root", "test"
	cfg.Params = map[string]string{"time_zone": "'+00:00'", "tidb_mem_quota_query": "104857600"}
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		c, err := db.Conn(ctx)
		if err == nil {
			t.Cleanup(func() { c.Close() })
			return c, db
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("isolated TiDB failed to start")
	return nil, nil
}

func groupSpec() Spec {
	return Spec{Strategy: TiDBTuple, Target: Target{Resource: "fixture", ServerUUID: TiDBClusterIdentity, Schema: "test", Table: "events"}, TimeColumn: "dt", CutoffUTC: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), TiDBScan: &TiDBScan{GroupIndex: "auto", AllowPrimary: true, PageRows: 5000, RowsPerSec: 10000, RequestsPerSec: 50, MaxGroups: 16, ProbeTimeout: 5 * time.Second}}
}

// These two releases sort the implicit handle with TopN for a bounded
// four-column lookup. They must reject this shape without an explicitly
// permitted primary scan. Keep the ordered-index expectations on other
// releases, including the 8.5.2 reference fixture.
func checkLegacyGroupPlan(t *testing.T, c *sql.Conn, spec Spec, p TiDBPlan) bool {
	t.Helper()
	ctx := context.Background()
	var version string
	if err := c.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(version, "-TiDB-v6.5.0") && !strings.HasSuffix(version, "-TiDB-v7.1.5") {
		return false
	}
	if p.Index != "PRIMARY" || p.Fallback != "index_plan" || len(p.GroupColumns) != 0 || !spec.TiDBScan.AllowPrimary {
		t.Fatal("expected explicit plan fallback", p.Index, p.Fallback)
	}
	cfg := *spec.TiDBScan
	cfg.AllowPrimary = false
	spec.TiDBScan = &cfg
	if _, err := (TiDBEngine{}).Plan(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}); !errors.Is(err, ErrPlan) {
		t.Fatal("unexpected admission without a safe index", err)
	}
	return true
}

func TestTiDBGroupedLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	e := TiDBEngine{}
	execSQL := func(s string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	execSQL("CREATE TABLE events (id bigint(22) NOT NULL AUTO_INCREMENT, dt varchar(32) DEFAULT NULL, p1 varchar(22) DEFAULT NULL,rpage varchar(200) DEFAULT NULL,business_key varchar(22) DEFAULT NULL, PRIMARY KEY (id) /*T![clustered_index] CLUSTERED */, KEY idx_1 (business_key,dt,p1,rpage)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;")
	spec := groupSpec()
	preview := func(cap int64) TiDBPlan {
		t.Helper()
		p, err := e.Plan(ctx, c, spec, CountRequest{Cap: cap, Timeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("index=%s fallback=%s count=%s/%d stats=%+v", p.Index, p.Fallback, p.Count.State, p.Count.Rows, p.ScanStats)
		return p
	}
	if p := preview(1); p.HighKey != nil || p.Count.Rows != 0 || p.Count.State != "exact" {
		t.Fatal("expected empty table")
	}
	execSQL("INSERT INTO events (dt,p1,rpage,business_key) VALUES ('2026-01-03',NULL,NULL,NULL),('2026-01-02','p','t','a'),(NULL,NULL,NULL,''),('2026-01-05','p','t','b'),('2026-01-05',NULL,NULL,NULL)")
	p := preview(1)
	primaryOnly := checkLegacyGroupPlan(t, c, spec, p)
	if (!primaryOnly && p.Index != "idx_1") || p.Count.State != "exact" || p.Count.Rows != 0 {
		t.Fatal("expected exact grouped zero")
	}
	reqFor := func(p TiDBPlan) TiDBRequest {
		t.Helper()
		writer, err := e.Acquire(ctx, c, p.Spec.Target, "local-lease")
		if err != nil {
			t.Fatal(err)
		}
		return TiDBRequest{Binding: Binding{TaskID: "test", RunID: "round", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}, Window: Window{Unlimited: true}, Plan: p, Writer: writer, Remaining: Limits{BatchSize: 1, RowsPerSec: 500, Statement: 3 * time.Second, Receipt: time.Second}, NextNumber: 1}
	}
	f := newTiDBFixture(t)
	var stats TiDBScanStats
	f.hooks.OnScan = func(s TiDBScanStats) { stats = s }
	run := func(req TiDBRequest) Result {
		t.Helper()
		r, err := e.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := r.Run(ctx)
		if err != nil {
			t.Fatalf("out=%+v err=%v", out, err)
		}
		return out
	}
	// The grouped zero defers a late backfill. A primary fallback instead
	// scans the full fixed range and must see the change inside HighKey.
	execSQL("UPDATE events SET dt='2025-12-01' WHERE id=5")
	initial := run(reqFor(p))
	if initial.Reason != oak.ControlledExhausted {
		t.Fatal(initial)
	}
	if primaryOnly {
		if initial.ConfirmedRows != 1 || stats.Rows != 5 || stats.Requests != 2 {
			t.Fatal("primary fallback skipped a backfill", initial, stats)
		}
	} else if initial.Batches != 0 || stats.Requests != 0 {
		t.Fatal(initial, stats)
	}
	execSQL("INSERT INTO events (dt,p1,rpage,business_key) VALUES ('2025-12-01',NULL,NULL,NULL),('2025-12-01',NULL,'',NULL),('2025-12-01','','',NULL),('2025-12-01T12:00','x','r',NULL),('2025-12-01',NULL,NULL,''),('2025-12-01','x',NULL,'a'),('2025-12-01','x','r','a'),('2025-12-01','x','r','a'),('2025-12-01','x','r','a ')")
	p = preview(1)
	if primaryOnly {
		checkLegacyGroupPlan(t, c, spec, p)
		if p.Count.State != "at_least" || p.Count.Rows != 1 {
			t.Fatal("expected a capped primary count", p.Count)
		}
		if out := run(reqFor(p)); out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 9 || f.receipts < 10 {
			t.Fatal(out)
		}
		var left string
		if err := c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left); err != nil || left != "1,2,3,4" {
			t.Fatal("wrong remaining rows", err, left)
		}
		return
	}
	if p.Index != "idx_1" || p.Count.State != "at_least" || p.Count.Rows != 1 {
		t.Fatal("expected capped count")
	}
	execSQL("INSERT INTO events(dt,business_key) VALUES ('2020-01-01','a')")
	req := reqFor(p)
	n := int64(1)
	req.Remaining.Rows = &n
	out := run(req)
	if out.Reason != oak.ControlledBudgetReached || out.ConfirmedRows != 1 || out.DurableCursor == nil {
		t.Fatal(out)
	}
	req.Resume = out.DurableCursor
	req.Confirmed = 1
	req.NextNumber = req.Resume.Number + 1
	req.Remaining.Rows = nil
	req.Binding.Epoch++
	encoded, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	req = TiDBRequest{}
	if err = json.Unmarshal(encoded, &req); err != nil {
		t.Fatal(err)
	}
	out = run(req)
	t.Logf("resumed grouped scan=%+v", stats)
	if out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 10 || f.receipts < 10 {
		t.Fatal(out)
	}
	var left int
	if err = c.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&left); err != nil || left != 5 {
		t.Fatal(err, left)
	}
	req = reqFor(preview(10))
	execSQL("ALTER TABLE events ALTER INDEX idx_1 INVISIBLE")
	if _, err = e.NewRun(ctx, c, req, f.hooks); !errors.Is(err, ErrStructure) {
		t.Fatal("drift", err)
	}
	if p := preview(1); p.Index != "PRIMARY" || p.Fallback == "" {
		t.Fatal("invisible index admitted")
	}
	execSQL("ALTER TABLE events ALTER INDEX idx_1 VISIBLE")
	spec.TiDBScan.MaxGroups = 2
	if p := preview(1); p.Index != "PRIMARY" || !strings.Contains(p.Fallback, "group") || p.ScanStats.Groups != 3 {
		t.Fatal("group limit")
	}
	spec.TiDBScan.MaxGroups = 16
	spec.Filters = []Filter{{Field: "business_key", Op: "=", ValueType: "string", Values: []string{"b"}}}
	p = preview(10)
	if p.Index != "PRIMARY" || p.Fallback != "index_ineligible" || p.Count.Rows != 0 || p.Count.State != "exact" {
		t.Fatal("filtered admission")
	}
	if out := run(reqFor(p)); out.ConfirmedRows != 0 {
		t.Fatal("filter bypass")
	}
	spec.Filters = nil
	execSQL("SET SESSION time_zone = '+08:00'")
	spec.Target.TimeRule = BeijingCalendar
	spec.CutoffUTC = time.Date(2026, 1, 2, 16, 5, 0, 0, time.UTC)
	p = preview(10)
	if p.Index != "idx_1" || p.Count.Rows != 2 || p.Count.State != "exact" {
		t.Fatal("Beijing day boundary")
	}
	if out := run(reqFor(p)); out.ConfirmedRows != 2 {
		t.Fatal("Beijing grouped deletion")
	}
	execSQL("INSERT INTO events(dt,business_key) VALUES ('2000-01-01','b')")
	p = preview(1)
	// Move the only eligible row to an already scanned group after
	// selection. The primary lock must not authorize its deletion.
	before := f.hooks.BeforeBatch
	f.hooks.BeforeBatch = func(ctx context.Context, b Batch) error {
		if strings.HasPrefix(string(b.Next.Key[0]), "row/") {
			execSQL("UPDATE events SET business_key='a' WHERE dt='2000-01-01'")
		}
		return before(ctx, b)
	}
	if out := run(reqFor(p)); out.ConfirmedRows != 0 {
		t.Fatal("group changed under lock")
	}
	f.hooks.BeforeBatch = before
	if out := run(reqFor(preview(1))); out.ConfirmedRows != 1 {
		t.Fatal("next round skipped backfill")
	}
}

// Keep the data shape deterministic so the read budget can be reproduced
// without a production profile, external fixture, or timing-based assertion.
func TestTiDBGroupedLocalSparse(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	execSQL := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	execSQL("CREATE TABLE events (id bigint NOT NULL PRIMARY KEY CLUSTERED,dt varchar(32),p1 varchar(22),rpage varchar(200),business_key varchar(22),INDEX idx_1 (business_key,dt,p1,rpage)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	execSQL("CREATE TABLE digits (d int PRIMARY KEY)")
	execSQL("INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)")
	execSQL(`INSERT INTO events SELECT n,'2026-01-03','p','r',LPAD(n%16,2,'0')
        FROM (SELECT 1+a.d+10*b.d+100*c.d+1000*d.d+10000*e.d AS n
        FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d CROSS JOIN digits e) seed
        WHERE n<=58500`)
	e := TiDBEngine{}
	spec := groupSpec()
	preview := func() TiDBPlan {
		t.Helper()
		p, err := e.PlanWithISOPrefix(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, 5000)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("preview index=%s count=%s/%d stats=%+v", p.Index, p.Count.State, p.Count.Rows, p.ScanStats)
		return p
	}
	execute := func(p TiDBPlan) (Result, TiDBScanStats) {
		t.Helper()
		f := newTiDBFixture(t)
		var stats TiDBScanStats
		f.hooks.OnScan = func(s TiDBScanStats) { stats = s }
		sess, err := e.Acquire(ctx, c, p.Spec.Target, "local-lease")
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{Binding: Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest}, Plan: p, Writer: sess, Window: Window{Unlimited: true}, NextNumber: 1, Remaining: Limits{BatchSize: 500, RowsPerSec: 500, Statement: 3 * time.Second, Receipt: time.Second}}
		r, err := e.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := r.Run(ctx)
		if err != nil || out.Reason != oak.ControlledExhausted {
			t.Fatal(err, out.Reason)
		}
		t.Logf("run index=%s receipts=%d confirmed=%d stats=%+v", p.Index, f.receipts, out.ConfirmedRows, stats)
		return out, stats
	}
	grouped := preview()
	if grouped.Count.State != "exact" || grouped.Count.Rows != 0 || grouped.ScanStats.Groups != 16 || grouped.ScanStats.Requests != 70 || grouped.ScanStats.Rows != 25 || grouped.Index != "idx_1" {
		t.Fatal("unexpected grouped empty round")
	}
	if out, stats := execute(grouped); out.Batches != 0 || stats.Requests != 0 {
		t.Fatal("extra empty scan")
	}
	spec.TiDBScan.GroupIndex = ""
	primary := preview()
	if primary.Count.State != "at_least" || primary.Count.Rows != 0 {
		t.Fatal("prefix was treated as exhaustive")
	}
	if out, stats := execute(primary); out.Batches != 12 || stats.Rows != 58500 || stats.Requests != 24 || out.ConfirmedRows != 0 {
		t.Fatal("wrong paced scan cost")
	}
	spec.TiDBScan.GroupIndex = "auto"
	execSQL("INSERT INTO events VALUES (58501,'2025-01-01','p','r','15')")
	sparse := preview()
	if checkLegacyGroupPlan(t, c, spec, sparse) {
		if sparse.Count.State != "at_least" || sparse.Count.Rows != 0 {
			t.Fatal("fallback prefix cannot prove an empty range", sparse.Count)
		}
		if out, stats := execute(sparse); out.ConfirmedRows != 1 || stats.Rows != 58501 || stats.Requests != 24 {
			t.Fatal("sparse primary fallback", out.ConfirmedRows, stats)
		}
		return
	}
	if sparse.Count.State != "at_least" || sparse.Count.Rows != 1 {
		t.Fatal("sparse count")
	}
	if out, stats := execute(sparse); out.ConfirmedRows != 1 || stats.Rows != 17 {
		t.Fatal("unexpected sparse run")
	}
	execSQL("UPDATE events SET dt='2025-01-01',business_key='00'")
	dense := preview()
	pos := tidbPosition{ordinal: 1, id: []byte("50000")}
	for i, v := range []string{"00", "2025-01-01", "p", "r"} {
		pos.fields[i] = sql.NullString{Valid: true, String: v}
	}
	query, err := dense.groupQuery(pos, 500)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := c.QueryContext(ctx, "EXPLAIN ANALYZE "+query.stmt, query.args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	vals := make([]sql.NullString, len(columns))
	dest := make([]any, len(columns))
	for i := range vals {
		dest[i] = &vals[i]
	}
	scanned := 0
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(vals[0].String, "IndexRangeScan") {
			scanned, err = strconv.Atoi(vals[2].String)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if rows.Err() != nil || rows.Close() != nil || scanned < 500 || scanned > 1024 {
		t.Fatal("late page scanned", scanned)
	}
	t.Logf("EXPLAIN ANALYZE dense page after 50000, limit 500, IndexRangeScan actRows=%d", scanned)
	page, err := dense.groupPage(ctx, c, newTiDBLimiter(spec.TiDBScan, 3*time.Second, nil), pos, 500, false)
	if err != nil || len(page) != 500 || string(page[0].Key[5]) != "50001" || string(page[499].Key[5]) != "50500" {
		t.Fatal("wrong dense page", err)
	}
}

// The largest handle can come first in index order. Resume after its
// receipt with the same inclusive ceiling and smaller handles still due.
func TestTiDBGroupedLocalResumeBounds(t *testing.T) {
	c, db := isolatedTiDB(t)
	ctx := context.Background()
	execSQL := func(stmt string, args ...any) {
		t.Helper()
		if _, err := c.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	execSQL(`CREATE TABLE events (id bigint PRIMARY KEY CLUSTERED,
		dt varchar(32) CHARACTER SET ascii COLLATE ascii_bin,
		p1 varchar(22) CHARACTER SET utf8 COLLATE utf8_bin,
		rpage varchar(200),business_key varchar(22),
		INDEX idx_1 (business_key,dt,p1,rpage)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`)
	execSQL("INSERT INTO events VALUES (100,'2010-01-01','x ',?, 'a  ')", "中\"\\\t ")
	keys := []string{"a ", "a", "a  ", "a\t", "b'", "c\"", "d\\", "e\t", "x\x00", "x\n", "中 文  ", "中文"}
	want := []string{"100"}
	for i, key := range keys {
		execSQL("INSERT INTO events VALUES (?, '2025-03-01', ?, ?, ?)", i+1, key, key, key)
		want = append(want, strconv.Itoa(i+1))
	}
	spec := groupSpec()
	e := TiDBEngine{}
	p, err := e.Plan(ctx, c, spec, CountRequest{Cap: 1, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	slot := 5
	if checkLegacyGroupPlan(t, c, spec, p) {
		slot = 0
		want = append(want[1:], "100")
	} else if p.Index != "idx_1" || p.ScanStats.Groups != int64(len(keys)-2) {
		t.Fatal("unexpected grouped plan", p.Index, p.ScanStats)
	}
	if p.Count.State != "at_least" || p.Count.Rows != 1 || string(p.HighKey[0]) != "100" {
		t.Fatal(err, p.Index, p.Fallback, p.Count, p.ScanStats)
	}
	f := newTiDBFixture(t)
	var got []string
	ack := f.hooks.AfterCommit
	f.hooks.AfterCommit = func(ctx context.Context, receipt Receipt) error {
		if receipt.AffectedRows == 1 {
			got = append(got, string(receipt.Batch.Next.Key[slot]))
		}
		return ack(ctx, receipt)
	}
	run := func(req TiDBRequest) Result {
		t.Helper()
		r, err := e.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := r.Run(ctx)
		if err != nil {
			t.Fatal(err, out.Phase, got)
		}
		return out
	}
	w, err := e.Acquire(ctx, c, p.Spec.Target, "local-lease")
	if err != nil {
		t.Fatal(err)
	}
	n := int64(1)
	req := TiDBRequest{
		Binding: Binding{TaskID: "test", RunID: "round", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
		Plan:    p, Writer: w, NextNumber: 1, Window: Window{Unlimited: true},
		Remaining: Limits{Rows: &n, BatchSize: 1, RowsPerSec: 500, Statement: 3 * time.Second, Receipt: time.Second},
	}
	out := run(req)
	if out.Reason != oak.ControlledBudgetReached || out.ConfirmedRows != 1 ||
		out.DurableCursor == nil || len(out.DurableCursor.Key) != slot+1 ||
		(slot == 5 && string(out.DurableCursor.Key[0]) != "row/1") ||
		string(out.DurableCursor.Key[slot]) != want[0] {
		t.Fatal(out)
	}
	req.Resume, req.Confirmed, req.NextNumber = out.DurableCursor, out.ConfirmedRows, out.DurableCursor.Number+1
	req.Remaining.Rows = nil
	req.Binding.Epoch++
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	var restored TiDBRequest
	if err := json.Unmarshal(b, &restored); err != nil {
		t.Fatal(err)
	}
	// Retire the first local connection, then acquire a new writer. The
	// production lease and distributed stop proof remain controller duties.
	if err := e.Release(ctx, c, w); err != nil {
		t.Fatal(err)
	}
	db.SetMaxIdleConns(0)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err = db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	restored.Writer, err = e.Acquire(ctx, c, p.Spec.Target, "next-local-lease")
	if err != nil || restored.Writer.ConnectionID == w.ConnectionID {
		t.Fatal("expected a different writer", err)
	}
	out = run(restored)
	if out.Reason != oak.ControlledExhausted || out.ConfirmedRows != int64(len(want)) || !slices.Equal(got, want) {
		t.Fatal(out, got)
	}
	t.Logf("resumed index=%s with Cap=1 BatchSize=1, groups=%d confirmed=%d", p.Index, p.ScanStats.Groups, out.ConfirmedRows)
}
