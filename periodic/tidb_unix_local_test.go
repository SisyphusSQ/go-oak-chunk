package periodic

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"
)

func isolatedTiDBConnWithZone(t *testing.T, db *sql.DB, zone string) *sql.Conn {
	t.Helper()
	ctx := context.Background()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.ExecContext(ctx, fmt.Sprintf("SET SESSION time_zone='%s', tidb_mem_quota_query=104857600", zone)); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestTiDBUnixLocal(t *testing.T) {
	_, db := isolatedTiDB(t)
	ctx := context.Background()
	e := TiDBEngine{}

	conn := isolatedTiDBConnWithZone(t, db, "+08:00")
	execSQL := func(c *sql.Conn, q string, args ...any) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q, args...); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	countSQL := func(c *sql.Conn, q string, args ...any) int64 {
		t.Helper()
		var n int64
		if err := c.QueryRowContext(ctx, q, args...).Scan(&n); err != nil {
			t.Fatalf("count %q: %v", q, err)
		}
		return n
	}

	type shapeCase struct {
		name     string
		ddl      string
		unsigned bool
	}
	shapes := []shapeCase{
		{
			name: "clustered_single_pk",
			ddl:  "CREATE TABLE %s (id BIGINT NOT NULL PRIMARY KEY /*T![clustered_index] CLUSTERED */, tenant INT NOT NULL, ts BIGINT NULL, KEY idx_ts (ts)) ENGINE=InnoDB",
		},
		{
			name:     "clustered_composite_pk_unsigned",
			ddl:      "CREATE TABLE %s (tenant VARCHAR(16) NOT NULL, id BIGINT UNSIGNED NOT NULL, ts BIGINT UNSIGNED NULL, PRIMARY KEY (tenant, id) /*T![clustered_index] CLUSTERED */) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin",
			unsigned: true,
		},
		{
			name: "nonclustered_rowid",
			ddl:  "CREATE TABLE %s (id BIGINT NOT NULL, tenant INT NOT NULL, ts BIGINT NULL, KEY idx_ts (ts)) ENGINE=InnoDB",
		},
	}

	for _, rule := range []string{UnixSeconds, UnixMilliseconds} {
		for _, sc := range shapes {
			tcName := rule + "_" + sc.name
			t.Run(tcName, func(t *testing.T) {
				table := "t_" + sc.name + "_" + map[string]string{UnixSeconds: "sec", UnixMilliseconds: "ms"}[rule]
				execSQL(conn, "DROP TABLE IF EXISTS "+quoted(table))
				execSQL(conn, fmt.Sprintf(sc.ddl, quoted(table)))

				cutoff := time.Date(2026, 3, 15, 8, 0, 0, 0, time.UTC)
				if rule == UnixMilliseconds {
					cutoff = cutoff.Add(250 * time.Millisecond)
				}
				spec := Spec{
					Strategy:   TiDBTuple,
					Target:     Target{Resource: "local-tidb", ServerUUID: TiDBClusterIdentity, Schema: "test", Table: table, TimeRule: rule},
					TimeColumn: "ts",
					CutoffUTC:  cutoff,
				}
				if sc.name == "clustered_composite_pk_unsigned" {
					spec.Filters = []Filter{{Field: "tenant", Op: "=", ValueType: "string", Values: []string{"t7"}}}
				} else {
					spec.Filters = []Filter{{Field: "tenant", Op: "=", ValueType: "integer", Values: []string{"7"}}}
				}

				bound := spec.unixCutoff()
				if sc.unsigned {
					execSQL(conn, "INSERT INTO "+quoted(table)+" (tenant,id,ts) VALUES ('t7',1,0),('t7',2,NULL),('t7',3,?),( 't7',4,? ),('t7',5,? ),('t7',6,? ),('t7',7,? ),('t8',8,1)",
						bound, bound+1, bound-10, bound-5, bound-1)
				} else {
					execSQL(conn, "INSERT INTO "+quoted(table)+" (id,tenant,ts) VALUES (1,7,0),(2,7,-1),(3,7,NULL),(4,7,?),(5,7,?),(6,7,?),(7,7,?),(8,7,?),(9,8,1)",
						bound, bound+1, bound-10, bound-5, bound-1)
				}

				plan, err := e.Plan(ctx, conn, spec, CountRequest{Cap: 10, Timeout: 5 * time.Second})
				if err != nil || plan.Count.State != "exact" || plan.Count.Rows != 3 {
					t.Fatalf("plan=%+v err=%v", plan.Count, err)
				}

				// Alternate unit must produce a distinct digest.
				altSpec := spec
				if rule == UnixSeconds {
					altSpec.Target.TimeRule = UnixMilliseconds
				} else {
					altSpec.Target.TimeRule = UnixSeconds
					altSpec.CutoffUTC = cutoff.Truncate(time.Second)
				}
				altPlan, err := e.Plan(ctx, conn, altSpec, CountRequest{Cap: 10, Timeout: 5 * time.Second})
				if err != nil || altPlan.Digest == plan.Digest {
					t.Fatalf("expected distinct digest for alternate unit: altErr=%v", err)
				}

				// Non-Unix Beijing rule on BIGINT must fail.
				beijingSpec := spec
				beijingSpec.Target.TimeRule = Beijing
				beijingSpec.CutoffUTC = cutoff.Truncate(time.Second)
				if _, err := e.Plan(ctx, conn, beijingSpec, CountRequest{Cap: 10, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
					t.Fatalf("expected ErrStructure for Beijing on BIGINT, got %v", err)
				}

				// Run first 2 rows (BatchSize=1, Rows=2), persist Plan+Cursor JSON, then resume on fresh conn.
				writer1, err := e.Acquire(ctx, conn, plan.Spec.Target, "lease-1")
				if err != nil {
					t.Fatal(err)
				}
				maxTwo := int64(2)
				var savedCursor Cursor
				hooks := TiDBHooks{
					BeforeBatch: func(context.Context, Batch) error { return nil },
					BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
						return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
					},
					BeforeCommit: func(context.Context, Batch) error { return nil },
					AfterCommit: func(_ context.Context, r Receipt) error {
						savedCursor = copyCursor(r.Batch.Next)
						return nil
					},
				}
				runner1, err := e.NewRun(ctx, conn, TiDBRequest{
					Binding:    Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: plan.Digest},
					Plan:       plan,
					Writer:     writer1,
					Window:     Window{Unlimited: true},
					Remaining:  Limits{BatchSize: 1, Rows: &maxTwo, RowsPerSec: 1000, Statement: 3 * time.Second, Receipt: time.Second},
					NextNumber: 1,
				}, hooks)
				if err != nil {
					t.Fatal(err)
				}
				out1, err := runner1.Run(ctx)
				if err != nil || out1.ConfirmedRows != 2 || out1.Batches != 2 || out1.DurableCursor == nil {
					t.Fatalf("first run: out=%+v err=%v", out1, err)
				}
				if err := e.Release(ctx, conn, writer1); err != nil {
					t.Fatal(err)
				}

				// Serialize and deserialize both TiDBPlan and Cursor, resume on fresh +08:00 connection.
				rawPlan, err := json.Marshal(plan)
				if err != nil {
					t.Fatal(err)
				}
				var restoredPlan TiDBPlan
				if err := json.Unmarshal(rawPlan, &restoredPlan); err != nil {
					t.Fatal(err)
				}
				restoredCursor := recoveryRoundTrip(t, &savedCursor)

				conn2 := isolatedTiDBConnWithZone(t, db, "+08:00")
				writer2, err := e.Acquire(ctx, conn2, restoredPlan.Spec.Target, "lease-2")
				if err != nil {
					t.Fatal(err)
				}
				runner2, err := e.NewRun(ctx, conn2, TiDBRequest{
					Binding:    Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 2, ApprovedDigest: restoredPlan.Digest},
					Plan:       restoredPlan,
					Writer:     writer2,
					Window:     Window{Unlimited: true},
					Remaining:  Limits{BatchSize: 1, RowsPerSec: 1000, Statement: 3 * time.Second, Receipt: time.Second},
					Resume:     restoredCursor,
					NextNumber: restoredCursor.Number + 1,
					Confirmed:  restoredCursor.Confirmed,
				}, hooks)
				if err != nil {
					t.Fatal(err)
				}
				out2, err := runner2.Run(ctx)
				if err != nil || out2.ConfirmedRows != 3 {
					t.Fatalf("resumed run: out=%+v err=%v", out2, err)
				}
				if err := e.Release(ctx, conn2, writer2); err != nil {
					t.Fatal(err)
				}

				// Verify surviving rows: non-positive, NULL, >= cutoff, and non-matching filter remain intact.
				wantSurviving := int64(6)
				if sc.unsigned {
					wantSurviving = 5
				}
				if got := countSQL(conn2, "SELECT COUNT(*) FROM "+quoted(table)); got != wantSurviving {
					t.Fatalf("surviving rows=%d want=%d", got, wantSurviving)
				}
				if got := countSQL(conn2, "SELECT COUNT(*) FROM "+quoted(table)+" WHERE ts > 0 AND ts < ? AND tenant = ?", bound, map[bool]any{true: "t7", false: 7}[sc.unsigned]); got != 0 {
					t.Fatalf("eligible rows still present: %d", got)
				}

				// Altering ts to DECIMAL(20,0) must fail plan & recheck.
				execSQL(conn2, "ALTER TABLE "+quoted(table)+" MODIFY COLUMN ts DECIMAL(20,0) NULL")
				if _, err := e.Plan(ctx, conn2, spec, CountRequest{Cap: 10, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
					t.Fatalf("expected ErrStructure after ALTER to DECIMAL, got %v", err)
				}
			})
		}
	}
}
