package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

func TestTiDBCheckPlanCompactFaults(t *testing.T) {
	faults := []string{
		"ok", "changed table", "pk", "revoked", "cascade", "trigger",
		"order drift", "order null", "order error", "index drift", "index dropped",
		"column drift", "identity", "session quota", "session timezone",
		"session commit", "session oom", "session user", "engine",
		"physical null", "visibility null", "foreign key null", "trigger null",
		"read error", "legacy 1193", "legacy 1054", "legacy 1054 invalid",
		"legacy both", "missing identity", "duplicate identity",
	}
	for _, fault := range faults {
		t.Run(fault, func(t *testing.T) {
			ctx := context.Background()
			f := newGroupedFixture(t)
			if err := f.preview(); err != nil {
				t.Fatal(err)
			}
			e := TiDBEngine{CompactChecks: true}
			writer := f.req.Writer
			var calls int
			var compactMode bool
			if err := f.conn.Raw(func(raw any) error {
				c := raw.(*mysqlScript)
				orig := c.query
				c.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
					if !compactMode {
						if q == tidbIdentitySQL+",@@global.tidb_mem_oom_action" {
							return mysqlRows("cluster,user,schema,conn,zone,version,auto,quota,oom", []driver.Value{TiDBClusterIdentity, "test@%", "app", int64(13), "+00:00", f.version, int64(1), int64(100 << 20), "cancel"}), nil
						}
						if q == "SELECT "+tidbDateOrdering {
							return mysqlRows("ord", []driver.Value{int64(1)}), nil
						}
						return orig(q, args)
					}
					calls++
					if !strings.Contains(q, "UNION ALL SELECT 1,") || !strings.Contains(q, "UNION ALL SELECT 2,") {
						t.Fatalf("unexpected non-compact query: %s", q)
					}
					if fault == "read error" {
						return nil, errors.New("unavailable")
					}
					if (fault == "legacy 1193" || fault == "legacy both") && strings.Contains(q, "@@global.tidb_mem_oom_action") {
						return nil, &mysql.MySQLError{Number: 1193}
					}
					if (fault == "legacy 1054" || fault == "legacy 1054 invalid" || fault == "legacy both") && strings.Contains(q, "t.TIDB_PK_TYPE") {
						return nil, &mysql.MySQLError{Number: 1054}
					}

					idRow := []driver.Value{
						int64(0),
						TiDBClusterIdentity, "test@%", "app", "13", "+00:00", f.version, "cancel", "InnoDB", "CLUSTERED",
						int64(1), int64(100 << 20), int64(31), int64(1), int64(0), int64(0), int64(1),
					}
					if strings.Contains(q, "t.TIDB_ROW_ID_SHARDING_INFO") {
						idRow[9] = "NOT_SHARDED(PK_IS_HANDLE)"
					}
					colID := []driver.Value{
						int64(1),
						"id", "bigint", "", "", "NO", nil, nil, nil, nil,
						int64(0), int64(0), int64(1), nil, nil, nil, nil,
					}
					colTS := []driver.Value{
						int64(1),
						"ts", "varchar(32)", "utf8mb4_bin", "", "YES", nil, nil, nil, nil,
						int64(128), int64(0), nil, nil, nil, nil, nil,
					}
					colTag := []driver.Value{
						int64(1),
						"tag", "int", "", "", "NO", nil, nil, nil, nil,
						int64(0), int64(0), nil, nil, nil, nil, nil,
					}
					idx1 := []driver.Value{
						int64(2),
						"idx_g", "BTREE", "A", "YES", "group_key", "varchar(32)", "utf8mb4_bin", "YES", "",
						int64(7), int64(1), int64(1), nil, int64(128), nil, nil,
					}
					idx2 := []driver.Value{
						int64(2),
						"idx_g", "BTREE", "A", "YES", "ts", "varchar(32)", "utf8mb4_bin", "YES", "",
						int64(7), int64(2), int64(1), nil, int64(128), nil, nil,
					}
					idx3 := []driver.Value{
						int64(2),
						"idx_g", "BTREE", "A", "YES", "p1", "varchar(32)", "utf8mb4_bin", "YES", "",
						int64(7), int64(3), int64(1), nil, int64(128), nil, nil,
					}
					idx4 := []driver.Value{
						int64(2),
						"idx_g", "BTREE", "A", "YES", "rpage", "varchar(32)", "utf8mb4_bin", "YES", "",
						int64(7), int64(4), int64(1), nil, int64(128), nil, nil,
					}

					switch fault {
					case "changed table":
						idRow[12] = int64(32)
					case "pk":
						idRow[9] = "NONCLUSTERED"
					case "revoked":
						idRow[13] = int64(0)
					case "cascade":
						idRow[14] = int64(1)
					case "trigger":
						idRow[15] = int64(1)
					case "order drift":
						idRow[16] = int64(2)
					case "order null":
						idRow[16] = nil
					case "order error":
						idRow[16] = int64(0)
					case "index drift":
						idx1[10], idx2[10], idx3[10], idx4[10] = int64(8), int64(8), int64(8), int64(8)
					case "column drift":
						colTS[2] = "varchar(64)"
					case "identity":
						idRow[4] = "14"
					case "session quota":
						idRow[11] = int64(200 << 20)
					case "session timezone":
						idRow[5] = "-05:00"
					case "session commit":
						idRow[10] = int64(0)
					case "session oom":
						idRow[7] = "log"
					case "session user":
						idRow[2] = "other@%"
					case "engine":
						idRow[8] = "MyISAM"
					case "physical null":
						idRow[12] = nil
					case "visibility null":
						idRow[13] = nil
					case "foreign key null":
						idRow[14] = nil
					case "trigger null":
						idRow[15] = nil
					case "legacy 1054 invalid":
						idRow[9] = "unknown"
					}

					var out [][]driver.Value
					switch fault {
					case "missing identity":
						out = [][]driver.Value{colID, colTS, colTag, idx1, idx2, idx3, idx4}
					case "duplicate identity":
						out = [][]driver.Value{idRow, idRow, colID, colTS, colTag, idx1, idx2, idx3, idx4}
					case "index dropped":
						out = [][]driver.Value{idRow, colID, colTS, colTag}
					default:
						// Deliberately return rows out of order to verify Go-side sorting matches SQL ORDER BY.
						out = [][]driver.Value{idx4, colID, idx2, idRow, colTS, idx1, colTag, idx3}
					}
					return mysqlRows("rk,s1,s2,s3,s4,s5,s6,s7,s8,s9,i1,i2,i3,i4,i5,i6,i7", out...), nil
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			check, err := e.writer(ctx, f.conn, writer, false)
			if err != nil {
				t.Fatal(err)
			}
			spec := f.req.Plan.Spec
			spec.TiDBScan.GroupDatePrefix = true
			base, err := e.shape(ctx, f.conn, spec, check)
			if err != nil {
				t.Fatal(err)
			}
			p := TiDBPlan{Plan: base, HighKey: f.req.Plan.HighKey}
			if ok, err := tidbGroupMetadata(ctx, f.conn, &p, "auto", false); err != nil || !ok {
				t.Fatal("date prefix setup", ok, err)
			}
			p.Digest, err = p.digest()
			if err != nil {
				t.Fatal(err)
			}
			compactMode = true

			got, err := e.checkPlanCompact(ctx, f.conn, writer, p, check.account, check.grantee, false, false)
			switch fault {
			case "ok":
				if err != nil || calls != 1 || got.Digest != p.Digest || got.Shape != p.Shape {
					t.Fatalf("ok failed: calls=%d err=%v digest=%q want=%q", calls, err, got.Digest, p.Digest)
				}
			case "legacy 1193", "legacy 1054":
				if err != nil || calls != 2 || got.Digest != p.Digest {
					t.Fatalf("%s failed: calls=%d err=%v", fault, calls, err)
				}
			case "legacy both":
				if err != nil || calls != 3 || got.Digest != p.Digest {
					t.Fatalf("%s failed: calls=%d err=%v", fault, calls, err)
				}
			case "changed table", "identity", "session quota", "session timezone", "session commit", "session oom", "session user", "missing identity", "duplicate identity":
				if !errors.Is(err, ErrIdentity) {
					t.Fatalf("%s: got %v, want ErrIdentity", fault, err)
				}
			default:
				if !errors.Is(err, ErrStructure) {
					t.Fatalf("%s: got %v, want ErrStructure", fault, err)
				}
			}
		})
	}
}

func TestTiDBCombinePlanCheckLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	e := TiDBEngine{CompactChecks: true}
	exec := func(s string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}

	for _, tc := range []struct {
		name string
		ddl  string
		idx  string
	}{
		{"grouped", "CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED, g VARCHAR(16), dt VARCHAR(32), x INT, KEY by_time(g, dt, x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin", "g,dt,x"},
		{"date_index", "CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED, g VARCHAR(16), dt VARCHAR(32), x INT, KEY by_time(dt, x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin", "dt,x"},
		{"primary_only", "CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED, g VARCHAR(16), dt VARCHAR(32), x INT) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin", ""},
		{"nonclustered", "CREATE TABLE events (id BIGINT PRIMARY KEY NONCLUSTERED, g VARCHAR(16), dt VARCHAR(32), x INT) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec("DROP TABLE IF EXISTS events")
			exec(tc.ddl)
			defer exec("DROP TABLE IF EXISTS events")
			exec("INSERT INTO events VALUES (1,'a','2025-12-01',1),(2,'a','2025-12-01',2),(3,'a','2025-12-01',3),(4,'a','2025-12-01',4),(5,'a','2025-12-01',5),(6,'a','2026-02-01',6)")

			spec := groupSpec()
			if tc.idx == "" {
				spec.TiDBScan = nil
				spec.Filters = []Filter{{Field: "g", Op: "=", ValueType: "string", Values: []string{"a"}}}
			} else {
				spec.TiDBScan.GroupDatePrefix = true
				spec.TiDBScan.SampleFromHigh = true
				spec.TiDBScan.FirstPageReadTimeout = 5 * time.Second
				spec.TiDBScan.GroupReadTimeout = 5 * time.Second
				spec.TiDBScan.RequestsPerSec = 1000
			}

			var p TiDBPlan
			var err error
			if tc.idx != "" {
				preview := TiDBPreview{
					HighReadTimeout: 3 * time.Second, ProbeHighGroup: true, ProbeGroupDate: true,
					AllowDateIndex: true, ProbeDateIndex: true, ProbeFirstDate: true,
					FirstGroupReadTimeout: 8 * time.Second,
					VerifyISO:             func(context.Context, TiDBISOCheck) (bool, error) { return true, nil },
				}
				p, err = e.PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, preview)
			} else {
				p, err = e.Plan(ctx, c, spec, CountRequest{Cap: 100, Timeout: 10 * time.Second})
			}
			if err != nil {
				t.Fatal("plan:", err)
			}
			w, err := e.Acquire(ctx, c, p.Spec.Target, "local")
			if err != nil {
				t.Fatal("acquire:", err)
			}

			// Verify direct parity between legacy checkPlan and checkPlanCompact on real TiDB.
			legacyPlan, initCheck, err := e.checkPlanWithInfo(ctx, c, w, p, true)
			if err != nil {
				t.Fatal("legacy checkPlan:", err)
			}
			compactPlan, err := e.checkPlanCompact(ctx, c, w, p, initCheck.account, initCheck.grantee, initCheck.oomConfig, initCheck.legacyPK)
			if err != nil {
				t.Fatal("compact checkPlan:", err)
			}
			if compactPlan.Shape != legacyPlan.Shape || compactPlan.Digest != legacyPlan.Digest || compactPlan.Index != legacyPlan.Index {
				t.Fatalf("parity mismatch: compact=(%q,%q,%q) legacy=(%q,%q,%q)", compactPlan.Shape, compactPlan.Digest, compactPlan.Index, legacyPlan.Shape, legacyPlan.Digest, legacyPlan.Index)
			}

			// Execute a full run with CombinePlanCheck=true and verify exact rows deleted.
			runFault := func(fault string) (Result, error, int) {
				t.Helper()
				exec("TRUNCATE TABLE events")
				exec("INSERT INTO events VALUES (1,'a','2025-12-01',1),(2,'a','2025-12-01',2),(3,'a','2025-12-01',3),(4,'a','2025-12-01',4),(5,'a','2025-12-01',5),(6,'a','2026-02-01',6)")
				var plan TiDBPlan
				if tc.idx != "" {
					preview := TiDBPreview{
						HighReadTimeout: 3 * time.Second, ProbeHighGroup: true, ProbeGroupDate: true,
						AllowDateIndex: true, ProbeDateIndex: true, ProbeFirstDate: true,
						FirstGroupReadTimeout: 8 * time.Second,
						VerifyISO:             func(context.Context, TiDBISOCheck) (bool, error) { return true, nil },
					}
					plan, err = e.PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, preview)
				} else {
					plan, err = e.Plan(ctx, c, spec, CountRequest{Cap: 100, Timeout: 10 * time.Second})
				}
				if err != nil {
					t.Fatal("plan for run:", err)
				}
				writer, err := e.Acquire(ctx, c, plan.Spec.Target, "local")
				if err != nil {
					t.Fatal("acquire for run:", err)
				}
				req := TiDBRequest{
					Plan:                             plan,
					Binding:                          Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: plan.Digest},
					Writer:                           writer,
					NextNumber:                       1,
					Window:                           Window{Unlimited: true},
					Remaining:                        Limits{BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: 10 * time.Second},
					UseFreshGroupReadTimeout:         tc.idx != "",
					UseContinuedDateIndexReadTimeout: tc.idx != "",
					UseContinuedGroupReadTimeout:     tc.idx != "",
					UseDateReadAhead:                 tc.idx != "",
					CombineDateChecks:                tc.idx != "",
					CombinePlanCheck:                 true,
				}
				f := newTiDBFixture(t)
				ack := f.hooks.AfterCommit
				f.hooks.AfterCommit = func(op context.Context, rc Receipt) error {
					if err := ack(op, rc); err != nil {
						return err
					}
					if rc.Number == 1 {
						switch fault {
						case "replace":
							exec("RENAME TABLE events TO prev_events")
							exec("CREATE TABLE events LIKE prev_events")
							exec("INSERT INTO events SELECT * FROM prev_events")
							exec("DROP TABLE prev_events")
						case "alter_col":
							exec("ALTER TABLE events MODIFY COLUMN dt VARCHAR(40)")
						case "recreate_idx":
							exec("ALTER TABLE events DROP INDEX by_time")
							exec("ALTER TABLE events ADD INDEX by_time(" + tc.idx + ")")
						}
					}
					return nil
				}
				runner, err := e.NewRun(ctx, c, req, f.hooks)
				if err != nil {
					t.Fatal("NewRun:", err)
				}
				res, runErr := runner.Run(ctx)
				return res, runErr, f.receipts
			}

			res, runErr, receipts := runFault("")
			if runErr != nil || res.Reason != oak.ControlledExhausted || res.CommittedRows != 5 || receipts < 3 {
				t.Fatalf("clean run failed: res=%+v err=%v receipts=%d", res, runErr, receipts)
			}
			var remaining int
			if err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&remaining); err != nil || remaining != 1 {
				t.Fatalf("remaining=%d err=%v, want 1", remaining, err)
			}

			// Same-name table swap must be caught immediately on batch 2 with 0 rows deleted on new table.
			res, runErr, _ = runFault("replace")
			if !errors.Is(runErr, ErrIdentity) || res.CommittedRows != 2 {
				t.Fatalf("replace: res=%+v err=%v, want ErrIdentity after 2 rows", res, runErr)
			}
			if err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&remaining); err != nil || remaining != 4 {
				t.Fatalf("replace remaining=%d err=%v, want 4 (0 deleted on new table)", remaining, err)
			}

			// Column DDL must be caught immediately on batch 2.
			res, runErr, _ = runFault("alter_col")
			if !errors.Is(runErr, ErrStructure) || res.CommittedRows != 2 {
				t.Fatalf("alter_col: res=%+v err=%v, want ErrStructure after 2 rows", res, runErr)
			}
			exec("DROP TABLE events")
			exec(tc.ddl)

			// Index drop+recreate with identical DDL (new physical INDEX_ID) must be caught on batch 2.
			if tc.idx != "" {
				res, runErr, _ = runFault("recreate_idx")
				if !errors.Is(runErr, ErrStructure) || res.CommittedRows != 2 {
					t.Fatalf("recreate_idx: res=%+v err=%v, want ErrStructure after 2 rows", res, runErr)
				}
			}
		})
	}
}
