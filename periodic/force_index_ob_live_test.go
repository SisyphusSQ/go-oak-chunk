//go:build goc_ob_live

package periodic

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

func openLiveOB(t *testing.T, dsn string) (*sql.DB, *sql.Conn) {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.ExecContext(ctx, "SET SESSION time_zone='+00:00', ob_query_timeout=3000000, ob_trx_timeout=3000000, ob_trx_idle_timeout=3000000, ob_trx_lock_timeout=1000000, autocommit=1, foreign_key_checks=1")
	if err != nil {
		t.Fatalf("configure OB session: %v", err)
	}
	return db, conn
}

func TestForceIndexAndGlobalIndexOBLive(t *testing.T) {
	directDSN := os.Getenv("GOC_OB_DIRECT_DSN")
	proxyDSN := os.Getenv("GOC_OB_PROXY_DSN")
	if directDSN == "" || proxyDSN == "" {
		t.Skip("GOC_OB_DIRECT_DSN and GOC_OB_PROXY_DSN required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	_, direct := openLiveOB(t, directDSN)
	schema := "goc_p3b"
	exec := func(q string) {
		t.Helper()
		if _, err := direct.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	queryInt := func(q string) int64 {
		t.Helper()
		var n int64
		if err := direct.QueryRowContext(ctx, q).Scan(&n); err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		return n
	}

	var tenantID int64
	if err := direct.QueryRowContext(ctx, "SELECT effective_tenant_id()").Scan(&tenantID); err != nil {
		t.Fatal(err)
	}
	serverUUID := "ob-tenant:bound-target:" + os.Getenv("GOC_OB_TENANT_ID")
	if os.Getenv("GOC_OB_TENANT_ID") == "" {
		serverUUID = "ob-tenant:bound-target:" + int64String(tenantID)
	}
	target := func(tbl string) Target {
		return Target{Resource: "ob-p3b", ServerUUID: serverUUID, Schema: schema, Table: tbl}
	}
	cutoff := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)

	exec("DROP TABLE IF EXISTS p3b_live_global")
	exec(`CREATE TABLE p3b_live_global (
		id BIGINT NOT NULL,
		ts DATETIME NOT NULL,
		tenant_id INT NOT NULL,
		PRIMARY KEY (id),
		KEY ix_a_local (ts) LOCAL,
		KEY ix_z_local (ts, id) LOCAL,
		KEY ix_ts_global (ts) GLOBAL,
		KEY ix_ts_pg (ts) GLOBAL PARTITION BY RANGE COLUMNS(ts) (
			PARTITION g0 VALUES LESS THAN ('2026-02-01'),
			PARTITION g1 VALUES LESS THAN ('2026-03-01')
		),
		KEY ix_wrong_local (tenant_id, ts) LOCAL,
		KEY ix_invis_local (ts) LOCAL INVISIBLE
	) PARTITION BY HASH(id) PARTITIONS 2`)
	t.Cleanup(func() {
		_, _ = direct.ExecContext(context.Background(), "DROP TABLE IF EXISTS goc_p3b.p3b_live_global")
	})
	exec(`INSERT INTO p3b_live_global VALUES
		(1,'2026-01-05 00:00:00',1),
		(2,'2026-01-10 00:00:00',1),
		(3,'2026-01-15 00:00:00',1),
		(4,'2026-01-20 00:00:00',1),
		(5,'2026-01-25 00:00:00',1),
		(6,'2026-02-01 00:00:00',1),
		(7,'2026-02-10 00:00:00',1)`)

	engine := OBEngine{}

	// 1. Default OBPartition ignores global index and picks first local index.
	autoSpec := Spec{Target: target("p3b_live_global"), Strategy: OBPartition, TimeColumn: "ts", CutoffUTC: cutoff}
	autoPlan, err := engine.Plan(ctx, direct, autoSpec, CountRequest{Cap: 100, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("auto OBPartition Plan: %v", err)
	}
	if autoPlan.GlobalIndex || autoPlan.Index != "ix_a_local" || len(autoPlan.Partitions) != 2 {
		t.Fatalf("unexpected auto plan: global=%v index=%q parts=%v", autoPlan.GlobalIndex, autoPlan.Index, autoPlan.Partitions)
	}

	// 2. ForceIndex on secondary LOCAL index selects ix_z_local and alters Shape/Digest.
	localForcedSpec := autoSpec
	localForcedSpec.ForceIndex = "ix_z_local"
	localForcedPlan, err := engine.Plan(ctx, direct, localForcedSpec, CountRequest{Cap: 100, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("forced local Plan: %v", err)
	}
	if localForcedPlan.GlobalIndex || localForcedPlan.Index != "ix_z_local" || localForcedPlan.Shape == autoPlan.Shape || localForcedPlan.Digest == autoPlan.Digest {
		t.Fatalf("unexpected forced local plan: global=%v index=%q", localForcedPlan.GlobalIndex, localForcedPlan.Index)
	}

	// 3. ForceIndex on unpartitioned GLOBAL index: Plan + OBProxy NewBoundRun + pause/resume + direct VerifyStopped.
	globalSpec := autoSpec
	globalSpec.ForceIndex = "ix_ts_global"
	globalPlan, err := engine.Plan(ctx, direct, globalSpec, CountRequest{Cap: 100, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("global Plan: %v", err)
	}
	if !globalPlan.GlobalIndex || globalPlan.Index != "ix_ts_global" || globalPlan.IndexID <= 0 || len(globalPlan.Partitions) != 1 || globalPlan.Partitions[0] != "" || globalPlan.Tablets[""] <= 0 || globalPlan.Count.Rows != 5 {
		t.Fatalf("unexpected global plan: %+v", globalPlan)
	}

	// Phase A: run 1 batch (2 rows) via OBProxy NewBoundRun.
	proxyDB1, proxy1 := openLiveOB(t, proxyDSN)
	route1, err := ReadOBRoute(ctx, proxy1)
	if err != nil || route1.Proxy == 0 {
		t.Fatalf("ReadOBRoute proxy1: route=%+v err=%v", route1, err)
	}
	w1 := Session{Target: globalPlan.Spec.Target, OBRoute: route1, ConnectionID: route1.Backend, Worker: "p3b-w1"}
	rowsLimit := int64(2)
	binding := Binding{TaskID: "p3b-task", RunID: "p3b-run", UnitID: "p3b-unit", ApprovedDigest: globalPlan.Digest, Epoch: 1}
	hooks := OBHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(context.Context, Receipt) error { return nil },
	}
	r1, _, err := engine.NewBoundRun(ctx, []*sql.Conn{proxy1}, OBRequest{
		Binding:    binding,
		Plan:       globalPlan,
		Writers:    []Session{w1},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 2, RowsPerSec: 10, Rows: &rowsLimit, Statement: 3 * time.Second, Receipt: 3 * time.Second},
		NextNumber: 1,
		Confirmed:  0,
	}, hooks)
	if err != nil {
		t.Fatalf("NewBoundRun phase A: %v", err)
	}
	res1, err := r1.Run(ctx)
	if err != nil {
		t.Fatalf("Run phase A: %v", err)
	}
	if res1.ConfirmedRows != 2 || res1.NextNumber != 2 {
		t.Fatalf("phase A result: confirmed=%d next=%d", res1.ConfirmedRows, res1.NextNumber)
	}
	if got := queryInt("SELECT COUNT(*) FROM p3b_live_global"); got != 5 {
		t.Fatalf("after phase A count = %d, want 5", got)
	}

	// Direct OB observer verifies OBProxy writer cannot claim stopped from absence alone (ob_session.go:205).
	_ = proxy1.Close()
	_ = proxyDB1.Close()
	time.Sleep(150 * time.Millisecond)
	_, observer := openLiveOB(t, directDSN)
	proof, err := engine.VerifyStopped(ctx, observer, Prior{Binding: binding, Writers: []Session{w1}})
	if !errors.Is(err, ErrStopProof) || proof.State != "inconclusive" {
		t.Fatalf("VerifyStopped direct on OBProxy writer: state=%q err=%v, want inconclusive/ErrStopProof", proof.State, err)
	}

	// Phase B: resume from cursor on a second OBProxy connection for remaining 3 rows.
	proxyDB2, proxy2 := openLiveOB(t, proxyDSN)
	route2, err := ReadOBRoute(ctx, proxy2)
	if err != nil || route2.Proxy == 0 {
		t.Fatalf("ReadOBRoute proxy2: route=%+v err=%v", route2, err)
	}
	w2 := Session{Target: globalPlan.Spec.Target, OBRoute: route2, ConnectionID: route2.Backend, Worker: "p3b-w2"}
	remRows := int64(10)
	binding2 := binding
	binding2.Epoch = 2
	r2, _, err := engine.NewBoundRun(ctx, []*sql.Conn{proxy2}, OBRequest{
		Binding:    binding2,
		Plan:       globalPlan,
		Writers:    []Session{w2},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 2, RowsPerSec: 10, Rows: &remRows, Statement: 3 * time.Second, Receipt: 3 * time.Second},
		Resume:     res1.Cursors,
		NextNumber: res1.NextNumber,
		Confirmed:  res1.ConfirmedRows,
	}, hooks)
	if err != nil {
		t.Fatalf("NewBoundRun phase B: %v", err)
	}
	res2, err := r2.Run(ctx)
	if err != nil {
		t.Fatalf("Run phase B: %v", err)
	}
	if res2.ConfirmedRows != 5 {
		t.Fatalf("phase B confirmed = %d, want 5", res2.ConfirmedRows)
	}
	if got := queryInt("SELECT COUNT(*) FROM p3b_live_global"); got != 2 {
		t.Fatalf("after phase B remaining = %d, want 2 (cutoff + later)", got)
	}
	_ = proxy2.Close()
	_ = proxyDB2.Close()

	// Phase C: direct OB writer on global index proves direct VerifyStopped == "stopped".
	exec("DROP TABLE IF EXISTS p3b_live_global_direct")
	exec(`CREATE TABLE p3b_live_global_direct (
		id BIGINT NOT NULL,
		ts DATETIME NOT NULL,
		PRIMARY KEY (id),
		KEY ix_ts_global (ts) GLOBAL
	) PARTITION BY HASH(id) PARTITIONS 2`)
	t.Cleanup(func() {
		_, _ = direct.ExecContext(context.Background(), "DROP TABLE IF EXISTS goc_p3b.p3b_live_global_direct")
	})
	exec(`INSERT INTO p3b_live_global_direct VALUES (1,'2026-01-05 00:00:00'),(2,'2026-02-10 00:00:00')`)
	gdSpec := Spec{Target: target("p3b_live_global_direct"), Strategy: OBPartition, TimeColumn: "ts", CutoffUTC: cutoff, ForceIndex: "ix_ts_global"}
	gdPlan, err := engine.Plan(ctx, direct, gdSpec, CountRequest{Cap: 100, Timeout: 10 * time.Second})
	if err != nil || !gdPlan.GlobalIndex || gdPlan.Count.Rows != 1 {
		t.Fatalf("direct global Plan: plan=%+v err=%v", gdPlan, err)
	}
	dwDB, dw := openLiveOB(t, directDSN)
	dwSess, err := engine.Acquire(ctx, dw, gdPlan.Spec.Target, "p3b-direct-w1")
	if err != nil || dwSess.OBRoute.Proxy != 0 {
		t.Fatalf("direct Acquire: sess=%+v err=%v", dwSess, err)
	}
	gdBinding := Binding{TaskID: "p3b-dtask", RunID: "p3b-drun", UnitID: "p3b-dunit", ApprovedDigest: gdPlan.Digest, Epoch: 1}
	gdRun, err := engine.NewRun(ctx, []*sql.Conn{dw}, OBRequest{
		Binding:    gdBinding,
		Plan:       gdPlan,
		Writers:    []Session{dwSess},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 2, RowsPerSec: 10, Statement: 3 * time.Second, Receipt: 3 * time.Second},
		NextNumber: 1,
		Confirmed:  0,
	}, hooks)
	if err != nil {
		t.Fatalf("direct NewRun: %v", err)
	}
	gdRes, err := gdRun.Run(ctx)
	if err != nil || gdRes.ConfirmedRows != 1 {
		t.Fatalf("direct Run: confirmed=%d err=%v", gdRes.ConfirmedRows, err)
	}
	_ = dw.Close()
	_ = dwDB.Close()
	time.Sleep(150 * time.Millisecond)
	dProof, err := engine.VerifyStopped(ctx, observer, Prior{Binding: gdBinding, Writers: []Session{dwSess}})
	if err != nil || dProof.State != "stopped" {
		t.Fatalf("direct VerifyStopped: state=%q err=%v, want stopped/nil", dProof.State, err)
	}

	// 4. Negative cases: partitioned GLOBAL, missing, case-mismatch, wrong-order, invisible.
	for _, bad := range []string{"ix_ts_pg", "ix_missing", "IX_TS_GLOBAL", "ix_wrong_local", "ix_invis_local"} {
		sp := autoSpec
		sp.ForceIndex = bad
		if _, err := engine.Plan(ctx, direct, sp, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("bad ForceIndex %q: got %v, want ErrStructure", bad, err)
		}
	}

	// 5. OBPrimary rejects ForceIndex with ErrPlan.
	primSpec := autoSpec
	primSpec.Strategy = OBPrimary
	primSpec.ForceIndex = "ix_ts_global"
	if _, err := engine.Plan(ctx, direct, primSpec, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrPlan) {
		t.Fatalf("OBPrimary ForceIndex: got %v, want ErrPlan", err)
	}

	// 6. OBTime with ForceIndex on non-partitioned table.
	exec("DROP TABLE IF EXISTS p3b_live_time")
	exec(`CREATE TABLE p3b_live_time (
		id BIGINT NOT NULL PRIMARY KEY,
		ts DATETIME NOT NULL,
		tenant_id INT NOT NULL,
		KEY ix_a_ts (ts),
		KEY ix_z_ts (ts, id),
		KEY ix_invis (ts) INVISIBLE
	)`)
	t.Cleanup(func() {
		_, _ = direct.ExecContext(context.Background(), "DROP TABLE IF EXISTS goc_p3b.p3b_live_time")
	})
	exec(`INSERT INTO p3b_live_time VALUES (1,'2026-01-10 00:00:00',1),(2,'2026-02-10 00:00:00',1)`)
	tSpec := Spec{Target: target("p3b_live_time"), Strategy: OBTime, TimeColumn: "ts", CutoffUTC: cutoff, ForceIndex: "ix_z_ts"}
	tPlan, err := engine.Plan(ctx, direct, tSpec, CountRequest{Cap: 100, Timeout: 5 * time.Second})
	if err != nil || tPlan.Index != "ix_z_ts" || tPlan.GlobalIndex {
		t.Fatalf("OBTime ForceIndex plan: index=%q global=%v err=%v", tPlan.Index, tPlan.GlobalIndex, err)
	}
	tSpec.ForceIndex = "ix_invis"
	if _, err := engine.Plan(ctx, direct, tSpec, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
		t.Fatalf("OBTime invisible ForceIndex: got %v, want ErrStructure", err)
	}

	// 7. Keyless partitioned table with non-null UK + covering global index vs non-covering.
	exec("DROP TABLE IF EXISTS p3b_live_uk_global")
	exec(`CREATE TABLE p3b_live_uk_global (
		part_k INT NOT NULL,
		biz_id BIGINT NOT NULL,
		ts DATETIME NOT NULL,
		UNIQUE KEY uk_biz (part_k, biz_id),
		KEY ix_global_short (ts) GLOBAL,
		KEY ix_global_cover (ts, part_k, biz_id) GLOBAL
	) PARTITION BY KEY(part_k) PARTITIONS 2`)
	t.Cleanup(func() {
		_, _ = direct.ExecContext(context.Background(), "DROP TABLE IF EXISTS goc_p3b.p3b_live_uk_global")
	})
	exec(`INSERT INTO p3b_live_uk_global VALUES (1,10,'2026-01-05 00:00:00'),(2,20,'2026-01-10 00:00:00'),(1,30,'2026-02-10 00:00:00')`)
	ukSpec := Spec{Target: target("p3b_live_uk_global"), Strategy: OBPartition, KeyIndex: "uk_biz", TimeColumn: "ts", CutoffUTC: cutoff, ForceIndex: "ix_global_short"}
	if _, err := engine.Plan(ctx, direct, ukSpec, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
		t.Fatalf("keyless UK non-covering global index: got %v, want ErrStructure", err)
	}
	ukSpec.ForceIndex = "ix_global_cover"
	ukPlan, err := engine.Plan(ctx, direct, ukSpec, CountRequest{Cap: 100, Timeout: 5 * time.Second})
	if err != nil || !ukPlan.GlobalIndex || ukPlan.Index != "ix_global_cover" || ukPlan.Count.Rows != 2 {
		t.Fatalf("keyless UK covering global index: plan=%+v err=%v", ukPlan, err)
	}
}

func int64String(n int64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
