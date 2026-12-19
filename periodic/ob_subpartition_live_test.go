//go:build goc_ob_live

package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

func obLiveConfig(t *testing.T) (directDSN, proxyDSN, schema string) {
	t.Helper()
	directDSN = os.Getenv("GOC_OB_LIVE_DIRECT_DSN")
	proxyDSN = os.Getenv("GOC_OB_LIVE_PROXY_DSN")
	schema = os.Getenv("GOC_OB_LIVE_SCHEMA")
	if directDSN == "" || schema == "" {
		t.Skip("GOC_OB_LIVE_DIRECT_DSN and GOC_OB_LIVE_SCHEMA required")
	}
	if !strings.HasPrefix(schema, "goc_p3a") {
		t.Fatalf("refusing to run live P3a test outside goc_p3a schema: %q", schema)
	}
	return directDSN, proxyDSN, schema
}

func openOBLiveConn(t *testing.T, dsn, timeZone string) (*sql.DB, *sql.Conn) {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	stmts := []string{
		"SET SESSION time_zone = '" + timeZone + "'",
		"SET SESSION autocommit = 1",
		"SET SESSION foreign_key_checks = 1",
		"SET SESSION ob_query_timeout = 3000000",
		"SET SESSION ob_trx_timeout = 3000000",
		"SET SESSION ob_trx_idle_timeout = 3000000",
		"SET SESSION ob_trx_lock_timeout = 1000000",
	}
	for _, stmt := range stmts {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("exec %q: %v", stmt, err)
		}
	}
	return db, conn
}

func obLiveTarget(t *testing.T, conn *sql.Conn, schema, table, timeRule string) Target {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var tenantID int64
	var user string
	if err := conn.QueryRowContext(ctx, "SELECT effective_tenant_id(), CURRENT_USER()").Scan(&tenantID, &user); err != nil {
		t.Fatalf("read identity: %v", err)
	}
	return Target{
		Resource:      "ob4-p3-local",
		ServerUUID:    fmt.Sprintf("ob-tenant:bound-target:%d", tenantID),
		Schema:        schema,
		Table:         table,
		TimeRule:      timeRule,
		AccountDigest: fmt.Sprintf("%x", sha256.Sum256([]byte(user))),
	}
}

func TestOBSubpartitionLiveDirectAndProxy(t *testing.T) {
	directDSN, proxyDSN, schema := obLiveConfig(t)
	_, setup := openOBLiveConn(t, directDSN, "+00:00")
	ctx := context.Background()
	engine := OBEngine{}

	exec := func(query string) {
		t.Helper()
		if _, err := setup.ExecContext(ctx, query); err != nil {
			t.Fatalf("exec %q: %v", query, err)
		}
	}
	rowCount := func(table string) int64 {
		t.Helper()
		var n int64
		if err := setup.QueryRowContext(ctx, "SELECT COUNT(*) FROM `"+schema+"`.`"+table+"`").Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		return n
	}

	// 1. One-level partitioned table: Subpartitioned=false and unchanged hash formula.
	exec("DROP TABLE IF EXISTS `" + schema + "`.`live_p1`")
	exec("CREATE TABLE `" + schema + "`.`live_p1` (id BIGINT NOT NULL, ts DATETIME NOT NULL, PRIMARY KEY (id, ts), KEY ix_ts (ts) LOCAL) " +
		"PARTITION BY RANGE COLUMNS(ts) (PARTITION p0 VALUES LESS THAN ('2026-02-01'), PARTITION p1 VALUES LESS THAN ('2026-03-01'))")
	exec("INSERT INTO `" + schema + "`.`live_p1` VALUES (1,'2026-01-05'),(2,'2026-01-25')")
	p1Target := obLiveTarget(t, setup, schema, "live_p1", "")
	p1Plan, err := engine.Plan(ctx, setup, Spec{Strategy: OBPartition, Target: p1Target, TimeColumn: "ts", CutoffUTC: time.Date(2026, 1, 20, 0, 0, 0, 0, time.UTC)}, CountRequest{Cap: 100, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("p1 Plan: %v", err)
	}
	if p1Plan.Subpartitioned || !slices.Equal(p1Plan.Partitions, []string{"p0", "p1"}) || p1Plan.Count.Rows != 1 {
		t.Fatalf("unexpected p1 plan: sub=%v parts=%v count=%+v", p1Plan.Subpartitioned, p1Plan.Partitions, p1Plan.Count)
	}
	wantP1Digest, err := planHash(p1Plan.Version, p1Plan.Spec, p1Plan.Shape)
	if err != nil || p1Plan.Digest != wantP1Digest {
		t.Fatalf("p1 digest formula changed: got %s want %s err %v", p1Plan.Digest, wantP1Digest, err)
	}

	// 2. RANGE COLUMNS + HASH subpartitioned table: Plan, Run (BatchSize=1), mid-run stop + resume, direct VerifyStopped.
	exec("DROP TABLE IF EXISTS `" + schema + "`.`live_sp_hash`")
	exec("CREATE TABLE `" + schema + "`.`live_sp_hash` (id BIGINT NOT NULL, ts DATETIME NOT NULL, v VARCHAR(16), PRIMARY KEY (id, ts), KEY ix_ts (ts) LOCAL) " +
		"PARTITION BY RANGE COLUMNS(ts) SUBPARTITION BY HASH(id) SUBPARTITIONS 2 " +
		"(PARTITION p0 VALUES LESS THAN ('2026-02-01'), PARTITION p1 VALUES LESS THAN ('2026-03-01'))")
	exec("INSERT INTO `" + schema + "`.`live_sp_hash` VALUES " +
		"(1,'2026-01-05','a'),(2,'2026-01-06','b'),(3,'2026-01-07','c'),(4,'2026-01-08','d')," +
		"(5,'2026-01-25','keep'),(6,'2026-02-05','keep')")
	rhTarget := obLiveTarget(t, setup, schema, "live_sp_hash", "")
	// OBTime must reject subpartitioned tables.
	if _, err := engine.Plan(ctx, setup, Spec{Strategy: OBTime, Target: rhTarget, TimeColumn: "ts", CutoffUTC: time.Date(2026, 1, 20, 0, 0, 0, 0, time.UTC)}, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
		t.Fatalf("expected OBTime ErrStructure on subpartitioned table, got %v", err)
	}
	rhPlan, err := engine.Plan(ctx, setup, Spec{Strategy: OBPartition, Target: rhTarget, TimeColumn: "ts", CutoffUTC: time.Date(2026, 1, 20, 0, 0, 0, 0, time.UTC)}, CountRequest{Cap: 100, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("rh Plan: %v", err)
	}
	if !rhPlan.Subpartitioned || len(rhPlan.Partitions) != 4 || rhPlan.Count.Rows != 4 || rhPlan.Count.State != "exact" {
		t.Fatalf("unexpected rh plan: sub=%v parts=%v count=%+v", rhPlan.Subpartitioned, rhPlan.Partitions, rhPlan.Count)
	}

	w1DB, w1Conn := openOBLiveConn(t, directDSN, "+00:00")
	w1, err := engine.Acquire(ctx, w1Conn, rhPlan.Spec.Target, "w1")
	if err != nil {
		t.Fatalf("Acquire w1: %v", err)
	}
	var savedCursors map[string]Cursor
	var savedNext int
	var savedConfirmed int64
	stopAfter := int64(2)
	runner1, err := engine.NewRun(ctx, []*sql.Conn{w1Conn}, OBRequest{
		Binding:    Binding{RunID: "rh-run", TaskID: "t1", UnitID: "u1", Epoch: 1, ApprovedDigest: rhPlan.Digest},
		Plan:       rhPlan,
		Writers:    []Session{w1},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 1, RowsPerSec: 100, Statement: 3 * time.Second, Receipt: 3 * time.Second, Rows: &stopAfter},
		NextNumber: 1,
	}, OBHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(_ context.Context, _ Receipt) error {
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewRun1: %v", err)
	}
	res1, err := runner1.Run(ctx)
	if err != nil {
		t.Fatalf("Run1: %v", err)
	}
	if res1.ConfirmedRows != 2 || res1.Frozen || len(res1.Pending) != 0 {
		t.Fatalf("unexpected Run1 result: %+v", res1)
	}
	savedCursors = res1.Cursors
	savedNext = res1.NextNumber
	savedConfirmed = res1.ConfirmedRows

	// Close w1 before VerifyStopped so the observer confirms the writer session is gone.
	_ = w1Conn.Close()
	_ = w1DB.Close()
	// Direct VerifyStopped on fresh observer must return "stopped".
	_, obsConn := openOBLiveConn(t, directDSN, "+00:00")
	proof, err := engine.VerifyStopped(ctx, obsConn, Prior{
		Binding: Binding{RunID: "rh-run", TaskID: "t1", UnitID: "u1", Epoch: 1, ApprovedDigest: rhPlan.Digest},
		Writers: []Session{w1},
	})
	if err != nil || proof.State != "stopped" {
		t.Fatalf("VerifyStopped direct: state=%q err=%v", proof.State, err)
	}

	// Resume on a new connection to finish remaining 2 rows across subpartitions.
	_, w2Conn := openOBLiveConn(t, directDSN, "+00:00")
	w2, err := engine.Acquire(ctx, w2Conn, rhPlan.Spec.Target, "w2")
	if err != nil {
		t.Fatalf("Acquire w2: %v", err)
	}
	runner2, err := engine.NewRun(ctx, []*sql.Conn{w2Conn}, OBRequest{
		Binding:    Binding{RunID: "rh-run", TaskID: "t1", UnitID: "u1", Epoch: 2, ApprovedDigest: rhPlan.Digest},
		Plan:       rhPlan,
		Writers:    []Session{w2},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 1, RowsPerSec: 100, Statement: 3 * time.Second, Receipt: 3 * time.Second},
		Resume:     savedCursors,
		NextNumber: savedNext,
		Confirmed:  savedConfirmed,
	}, OBHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(context.Context, Receipt) error { return nil },
	})
	if err != nil {
		t.Fatalf("NewRun2: %v", err)
	}
	res2, err := runner2.Run(ctx)
	if err != nil {
		t.Fatalf("Run2: %v", err)
	}
	if res2.ConfirmedRows != 4 || rowCount("live_sp_hash") != 2 {
		t.Fatalf("unexpected Run2: confirmed=%d remaining=%d", res2.ConfirmedRows, rowCount("live_sp_hash"))
	}

	// 3. Named RANGE COLUMNS + LIST COLUMNS subpartitioned table (EXPLAIN emits internal p<i>sp<j>).
	exec("DROP TABLE IF EXISTS `" + schema + "`.`live_sp_list`")
	exec("CREATE TABLE `" + schema + "`.`live_sp_list` (id BIGINT NOT NULL, ts DATETIME NOT NULL, region INT NOT NULL, PRIMARY KEY (id, ts, region), KEY ix_ts (ts) LOCAL) " +
		"PARTITION BY RANGE COLUMNS(ts) SUBPARTITION BY LIST COLUMNS(region) (" +
		"PARTITION p0 VALUES LESS THAN ('2026-02-01') (SUBPARTITION p0_a VALUES IN (1), SUBPARTITION p0_b VALUES IN (2))," +
		"PARTITION p1 VALUES LESS THAN ('2026-03-01') (SUBPARTITION p1_a VALUES IN (1), SUBPARTITION p1_b VALUES IN (2)))")
	exec("INSERT INTO `" + schema + "`.`live_sp_list` VALUES " +
		"(1,'2026-01-05',1),(2,'2026-01-06',2),(3,'2026-01-25',1),(4,'2026-02-05',2)")
	rlTarget := obLiveTarget(t, setup, schema, "live_sp_list", "")
	rlPlan, err := engine.Plan(ctx, setup, Spec{Strategy: OBPartition, Target: rlTarget, TimeColumn: "ts", CutoffUTC: time.Date(2026, 1, 20, 0, 0, 0, 0, time.UTC)}, CountRequest{Cap: 100, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("rl Plan: %v", err)
	}
	if !rlPlan.Subpartitioned || !slices.Equal(rlPlan.Partitions, []string{"p0_a", "p0_b", "p1_a", "p1_b"}) || rlPlan.Count.Rows != 2 {
		t.Fatalf("unexpected rl plan: sub=%v parts=%v count=%+v", rlPlan.Subpartitioned, rlPlan.Partitions, rlPlan.Count)
	}

	// 4. OBProxy NewBoundRun + Run on live_sp_list (if proxy DSN supplied).
	if proxyDSN != "" {
		pxDB, pxConn := openOBLiveConn(t, proxyDSN, "+00:00")
		pxSess, err := engine.Acquire(ctx, pxConn, rlPlan.Spec.Target, "px1")
		if err != nil {
			t.Fatalf("proxy Acquire: %v", err)
		}
		if pxSess.OBRoute.Proxy == 0 {
			t.Fatalf("expected nonzero proxy session ID")
		}
		pxSess.obConn = nil
		runnerPX, _, err := engine.NewBoundRun(ctx, []*sql.Conn{pxConn}, OBRequest{
			Binding:    Binding{RunID: "rl-px", TaskID: "t2", UnitID: "u2", Epoch: 1, ApprovedDigest: rlPlan.Digest},
			Plan:       rlPlan,
			Writers:    []Session{pxSess},
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 10, RowsPerSec: 100, Statement: 3 * time.Second, Receipt: 3 * time.Second},
			NextNumber: 1,
		}, OBHooks{
			BeforeBatch: func(context.Context, Batch) error { return nil },
			BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
				return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
			},
			AfterCommit: func(context.Context, Receipt) error { return nil },
		})
		if err != nil {
			t.Fatalf("proxy NewBoundRun: %v", err)
		}
		resPX, err := runnerPX.Run(ctx)
		if err != nil {
			t.Fatalf("proxy Run: %v", err)
		}
		if resPX.ConfirmedRows != 2 || rowCount("live_sp_list") != 2 {
			t.Fatalf("unexpected proxy Run: confirmed=%d remaining=%d", resPX.ConfirmedRows, rowCount("live_sp_list"))
		}
		_ = pxConn.Close()
		_ = pxDB.Close()
	}

	// 5. Subpartitioned BIGINT Unix milliseconds (+08:00), DATE, and non-null UK.
	_, setup08 := openOBLiveConn(t, directDSN, "+08:00")
	exec08 := func(q string) {
		t.Helper()
		if _, err := setup08.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec08 %q: %v", q, err)
		}
	}
	exec08("DROP TABLE IF EXISTS `" + schema + "`.`live_sp_unix`")
	exec08("CREATE TABLE `" + schema + "`.`live_sp_unix` (id BIGINT NOT NULL, ts BIGINT NOT NULL, PRIMARY KEY (id, ts), KEY ix_ts (ts) LOCAL) " +
		"PARTITION BY RANGE(ts) SUBPARTITION BY HASH(id) SUBPARTITIONS 2 " +
		"(PARTITION p0 VALUES LESS THAN (2000000000000), PARTITION p1 VALUES LESS THAN (MAXVALUE))")
	exec08("INSERT INTO `" + schema + "`.`live_sp_unix` VALUES (1,1700000000000),(2,1800000000000)")
	uxTarget := obLiveTarget(t, setup08, schema, "live_sp_unix", UnixMilliseconds)
	uxPlan, err := engine.Plan(ctx, setup08, Spec{Strategy: OBPartition, Target: uxTarget, TimeColumn: "ts", CutoffUTC: time.UnixMilli(1750000000000).UTC()}, CountRequest{Cap: 100, Timeout: 5 * time.Second})
	if err != nil || !uxPlan.Subpartitioned || uxPlan.Count.Rows != 1 {
		t.Fatalf("unix plan failed: sub=%v count=%+v err=%v", uxPlan.Subpartitioned, uxPlan.Count, err)
	}
	// Run unix subpartition cleanup end-to-end.
	_, uxWConn := openOBLiveConn(t, directDSN, "+08:00")
	uxW, err := engine.Acquire(ctx, uxWConn, uxPlan.Spec.Target, "ux1")
	if err != nil {
		t.Fatalf("unix Acquire: %v", err)
	}
	uxRunner, err := engine.NewRun(ctx, []*sql.Conn{uxWConn}, OBRequest{
		Binding:    Binding{RunID: "ux-run", TaskID: "t3", UnitID: "u3", Epoch: 1, ApprovedDigest: uxPlan.Digest},
		Plan:       uxPlan,
		Writers:    []Session{uxW},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 10, RowsPerSec: 100, Statement: 3 * time.Second, Receipt: 3 * time.Second},
		NextNumber: 1,
	}, OBHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(context.Context, Receipt) error { return nil },
	})
	if err != nil {
		t.Fatalf("unix NewRun: %v", err)
	}
	uxRes, err := uxRunner.Run(ctx)
	if err != nil || uxRes.ConfirmedRows != 1 || rowCount("live_sp_unix") != 1 {
		t.Fatalf("unix Run: confirmed=%d remaining=%d err=%v", uxRes.ConfirmedRows, rowCount("live_sp_unix"), err)
	}

	exec("DROP TABLE IF EXISTS `" + schema + "`.`live_sp_date_uk`")
	exec("CREATE TABLE `" + schema + "`.`live_sp_date_uk` (k1 BIGINT NOT NULL, ts DATE NOT NULL, UNIQUE KEY uk_k (k1, ts), KEY ix_ts (ts, k1) LOCAL) " +
		"PARTITION BY RANGE COLUMNS(ts) SUBPARTITION BY HASH(k1) SUBPARTITIONS 2 " +
		"(PARTITION p0 VALUES LESS THAN ('2026-02-01'), PARTITION p1 VALUES LESS THAN ('2026-03-01'))")
	exec("INSERT INTO `" + schema + "`.`live_sp_date_uk` VALUES (1,'2026-01-05'),(2,'2026-01-25')")
	ukTarget := obLiveTarget(t, setup, schema, "live_sp_date_uk", "")
	ukPlan, err := engine.Plan(ctx, setup, Spec{Strategy: OBPartition, Target: ukTarget, TimeColumn: "ts", KeyIndex: "uk_k", CutoffUTC: time.Date(2026, 1, 20, 0, 0, 0, 0, time.UTC)}, CountRequest{Cap: 100, Timeout: 5 * time.Second})
	if err != nil || !ukPlan.Subpartitioned || ukPlan.Count.Rows != 1 {
		t.Fatalf("date+uk plan failed: sub=%v count=%+v err=%v", ukPlan.Subpartitioned, ukPlan.Count, err)
	}
	_, ukWConn := openOBLiveConn(t, directDSN, "+00:00")
	ukW, err := engine.Acquire(ctx, ukWConn, ukPlan.Spec.Target, "uk1")
	if err != nil {
		t.Fatalf("uk Acquire: %v", err)
	}
	ukRunner, err := engine.NewRun(ctx, []*sql.Conn{ukWConn}, OBRequest{
		Binding:    Binding{RunID: "uk-run", TaskID: "t4", UnitID: "u4", Epoch: 1, ApprovedDigest: ukPlan.Digest},
		Plan:       ukPlan,
		Writers:    []Session{ukW},
		Window:     Window{Unlimited: true},
		Remaining:  Limits{BatchSize: 10, RowsPerSec: 100, Statement: 3 * time.Second, Receipt: 3 * time.Second},
		NextNumber: 1,
	}, OBHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(context.Context, Receipt) error { return nil },
	})
	if err != nil {
		t.Fatalf("uk NewRun: %v", err)
	}
	ukRes, err := ukRunner.Run(ctx)
	if err != nil || ukRes.ConfirmedRows != 1 || rowCount("live_sp_date_uk") != 1 {
		t.Fatalf("uk Run: confirmed=%d remaining=%d err=%v", ukRes.ConfirmedRows, rowCount("live_sp_date_uk"), err)
	}

	// 6. DDL drift: dropping a partition invalidates the approved subpartition plan.
	exec("ALTER TABLE `" + schema + "`.`live_sp_hash` DROP PARTITION p1")
	if _, _, err := obCatalogRecheck(ctx, setup, &w2, rhPlan); !errors.Is(err, ErrStructure) {
		t.Fatalf("expected ErrStructure after DROP PARTITION, got %v", err)
	}
}
