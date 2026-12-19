//go:build goc_mysql_local && (darwin || linux)

package periodic

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestMySQLUniqueKeyLocal(t *testing.T) {
	ctx := context.Background()
	s := startLocal(t)
	var eng MySQLEngine
	cutoff := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

	execAdmin := func(stmt string) {
		t.Helper()
		if _, err := s.admin.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("admin exec %q failed: %v", stmt, err)
		}
	}

	// 1. Zero digest regression on existing PK table: KeyIndex="" vs KeyIndex="PRIMARY".
	execAdmin(`CREATE TABLE pk_baseline (
		id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
		created_at DATETIME NOT NULL,
		KEY idx_created (created_at)
	) ENGINE=InnoDB`)
	execAdmin(`INSERT INTO pk_baseline VALUES (1, '2026-02-01 00:00:00'), (2, '2026-03-05 00:00:00')`)
	{
		conn := s.connect(t, "root", s.target.Schema)
		baseTarget := s.target
		baseTarget.Table = "pk_baseline"
		p1, err := eng.Plan(ctx, conn, Spec{Target: baseTarget, Strategy: MySQLTime, TimeColumn: "created_at", CutoffUTC: cutoff}, CountRequest{Cap: 100, Timeout: 2 * time.Second})
		if err != nil {
			t.Fatalf("baseline Plan empty KeyIndex failed: %v", err)
		}
		p2, err := eng.Plan(ctx, conn, Spec{Target: baseTarget, Strategy: MySQLTime, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: "PRIMARY"}, CountRequest{Cap: 100, Timeout: 2 * time.Second})
		if err != nil {
			t.Fatalf("baseline Plan PRIMARY KeyIndex failed: %v", err)
		}
		if p1.Shape != p2.Shape || p1.Digest != p2.Digest {
			t.Fatalf("PK digest mismatch: empty=(%s,%s) primary=(%s,%s)", p1.Shape, p1.Digest, p2.Shape, p2.Digest)
		}
	}

	// 2. Rejections on invalid UK tables.
	execAdmin(`CREATE TABLE uk_nullable (
		biz_id BIGINT UNSIGNED NULL,
		created_at DATETIME NOT NULL,
		UNIQUE KEY uk_biz (biz_id),
		KEY idx_created (created_at)
	) ENGINE=InnoDB`)
	execAdmin(`CREATE TABLE uk_prefix (
		biz_code VARCHAR(64) NOT NULL,
		created_at DATETIME NOT NULL,
		UNIQUE KEY uk_code (biz_code(16)),
		KEY idx_created (created_at)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`)
	execAdmin(`CREATE TABLE uk_non_unique (
		biz_id BIGINT UNSIGNED NOT NULL,
		created_at DATETIME NOT NULL,
		KEY idx_biz (biz_id),
		KEY idx_created (created_at)
	) ENGINE=InnoDB`)
	execAdmin(`CREATE TABLE uk_generated (
		raw_id BIGINT UNSIGNED NOT NULL,
		gen_id BIGINT UNSIGNED GENERATED ALWAYS AS (raw_id + 1) STORED NOT NULL,
		created_at DATETIME NOT NULL,
		UNIQUE KEY uk_gen (gen_id),
		KEY idx_created (created_at)
	) ENGINE=InnoDB`)

	for _, tc := range []struct {
		table    string
		keyIndex string
	}{
		{"uk_nullable", "uk_biz"},
		{"uk_prefix", "uk_code"},
		{"uk_non_unique", "idx_biz"},
		{"uk_generated", "uk_gen"},
	} {
		t.Run("reject_"+tc.table, func(t *testing.T) {
			conn := s.connect(t, "root", s.target.Schema)
			target := s.target
			target.Table = tc.table
			_, err := eng.Plan(ctx, conn, Spec{Target: target, Strategy: MySQLTime, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: tc.keyIndex}, CountRequest{Cap: 100, Timeout: 2 * time.Second})
			if !errors.Is(err, ErrStructure) {
				t.Fatalf("table %s: err = %v, want ErrStructure", tc.table, err)
			}
		})
	}

	// MySQLPrimary must reject keyless table.
	t.Run("reject_primary_strategy_on_keyless", func(t *testing.T) {
		conn := s.connect(t, "root", s.target.Schema)
		target := s.target
		target.Table = "uk_non_unique"
		var primaryEng PrimaryEngine
		if _, err := primaryEng.Plan(ctx, conn, Spec{Target: target, Strategy: MySQLPrimary, TimeColumn: "created_at", CutoffUTC: cutoff}, CountRequest{Cap: 100, Timeout: 2 * time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("MySQLPrimary on keyless table err = %v, want ErrStructure", err)
		}
		if _, err := primaryEng.Plan(ctx, conn, Spec{Target: target, Strategy: MySQLPrimary, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: "idx_biz"}, CountRequest{Cap: 100, Timeout: 2 * time.Second}); !errors.Is(err, ErrPlan) {
			t.Fatalf("MySQLPrimary with KeyIndex err = %v, want ErrPlan", err)
		}
	})

	// 3. Valid single-column non-null UK on keyless table: paged delete + cursor resume.
	execAdmin(`CREATE TABLE uk_single (
		biz_id BIGINT UNSIGNED NOT NULL,
		created_at DATETIME NOT NULL,
		payload VARCHAR(32) NOT NULL DEFAULT '',
		UNIQUE KEY uk_biz (biz_id),
		KEY idx_created (created_at)
	) ENGINE=InnoDB`)
	execAdmin(`INSERT INTO uk_single VALUES
		(101, '2026-02-01 00:00:00', 'old1'),
		(102, '2026-02-01 00:00:00', 'old2'),
		(103, '2026-02-02 00:00:00', 'old3'),
		(104, '2026-03-01 00:00:00', 'keep1'),
		(105, '2026-03-05 00:00:00', 'keep2')`)
	for i := 200; i < 240; i++ {
		if _, err := s.admin.ExecContext(ctx, "INSERT INTO uk_single VALUES (?, '2026-03-10 00:00:00', 'keep')", i); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("single_col_uk_paged_delete_and_resume", func(t *testing.T) {
		conn := s.connect(t, "root", s.target.Schema)
		target := s.target
		target.Table = "uk_single"
		spec := Spec{Target: target, Strategy: MySQLTime, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: "uk_biz"}
		plan, err := eng.Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 2 * time.Second})
		if err != nil {
			t.Fatalf("Plan uk_single failed: %v", err)
		}
		if plan.Count.State != "exact" || plan.Count.Rows != 3 || plan.Spec.KeyIndex != "uk_biz" || len(plan.PK) != 1 || plan.PK[0].Name != "biz_id" {
			t.Fatalf("unexpected uk_single plan: %+v", plan)
		}
		writer, err := eng.Acquire(ctx, conn, plan.Spec.Target, "uk-single-lock")
		if err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}
		defer func() { _ = eng.Release(ctx, conn, writer) }()

		// Run 1: delete 2 rows with batchSize=2, maxRows=2.
		maxTwo := int64(2)
		var savedCursor *Cursor
		hooks := MySQLHooks{
			BeforeBatch: func(context.Context, Batch) error { return nil },
			BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
				return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
			},
			AfterCommit: func(_ context.Context, r Receipt) error {
				c := copyCursor(r.Batch.Next)
				savedCursor = &c
				return nil
			},
		}
		runner1, err := eng.NewRun(ctx, conn, MySQLRequest{
			Lag:        LagAdmission{Mode: LagConfirmedEmpty, EvidenceRef: "ev-1", PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true},
			Binding:    Binding{TaskID: "1", RunID: "r1", UnitID: "u1", ApprovedDigest: plan.Digest, Epoch: 1},
			Plan:       plan,
			Writer:     writer,
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 2, RowsPerSec: 1000, Rows: &maxTwo, Statement: 2 * time.Second, Receipt: 2 * time.Second},
			NextNumber: 1,
		}, hooks)
		if err != nil {
			t.Fatalf("NewRun 1 failed: %v", err)
		}
		res1, err := runner1.Run(ctx)
		if err != nil || res1.Reason != oak.ControlledBudgetReached || res1.ConfirmedRows != 2 || savedCursor == nil {
			t.Fatalf("Run 1 = (%+v, %v), want budget reached 2 rows", res1, err)
		}

		// Run 2: resume from savedCursor and exhaust remaining 1 eligible row.
		runner2, err := eng.NewRun(ctx, conn, MySQLRequest{
			Lag:        LagAdmission{Mode: LagConfirmedEmpty, EvidenceRef: "ev-2", PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true},
			Binding:    Binding{TaskID: "1", RunID: "r1", UnitID: "u1", ApprovedDigest: plan.Digest, Epoch: 2},
			Plan:       plan,
			Writer:     writer,
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 2, RowsPerSec: 1000, Statement: 2 * time.Second, Receipt: 2 * time.Second},
			Resume:     savedCursor,
			NextNumber: savedCursor.Number + 1,
			Confirmed:  savedCursor.Confirmed,
		}, hooks)
		if err != nil {
			t.Fatalf("NewRun 2 failed: %v", err)
		}
		res2, err := runner2.Run(ctx)
		if err != nil || res2.Reason != oak.ControlledExhausted || res2.ConfirmedRows != 3 {
			t.Fatalf("Run 2 = (%+v, %v), want exhausted 3 total rows", res2, err)
		}

		var remaining int
		if err := s.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM uk_single").Scan(&remaining); err != nil || remaining != 42 {
			t.Fatalf("remaining rows = (%d, %v), want 42", remaining, err)
		}
	})

	// 4. Valid composite non-null UK on keyless table: paged delete, lock-dedup, resume.
	execAdmin(`CREATE TABLE uk_composite (
		tenant_id VARCHAR(16) NOT NULL,
		biz_seq BIGINT UNSIGNED NOT NULL,
		created_at DATETIME NOT NULL,
		UNIQUE KEY uk_tenant_seq (tenant_id, biz_seq),
		KEY idx_created (created_at)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`)
	execAdmin(`INSERT INTO uk_composite VALUES
		('a', 1, '2026-02-01 00:00:00'),
		('a', 2, '2026-02-01 00:00:00'),
		('b', 1, '2026-02-01 00:00:00'),
		('b', 2, '2026-02-02 00:00:00'),
		('c', 1, '2026-03-02 00:00:00')`)
	for i := 0; i < 40; i++ {
		if _, err := s.admin.ExecContext(ctx, "INSERT INTO uk_composite VALUES ('retained', ?, '2026-03-10 00:00:00')", i); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("composite_uk_paged_delete_and_resume", func(t *testing.T) {
		conn := s.connect(t, "root", s.target.Schema)
		target := s.target
		target.Table = "uk_composite"
		spec := Spec{Target: target, Strategy: MySQLTime, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: "uk_tenant_seq"}
		plan, err := eng.Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 2 * time.Second})
		if err != nil {
			t.Fatalf("Plan uk_composite failed: %v", err)
		}
		if plan.Count.State != "exact" || plan.Count.Rows != 4 || len(plan.PK) != 2 || plan.PK[0].Name != "tenant_id" || plan.PK[1].Name != "biz_seq" {
			t.Fatalf("unexpected uk_composite plan: %+v", plan)
		}
		writer, err := eng.Acquire(ctx, conn, plan.Spec.Target, "uk-composite-lock")
		if err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}
		defer func() { _ = eng.Release(ctx, conn, writer) }()

		hooks := MySQLHooks{
			BeforeBatch: func(context.Context, Batch) error { return nil },
			BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
				return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
			},
			AfterCommit: func(context.Context, Receipt) error { return nil },
		}
		runner, err := eng.NewRun(ctx, conn, MySQLRequest{
			Lag:        LagAdmission{Mode: LagConfirmedEmpty, EvidenceRef: "ev-comp", PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true},
			Binding:    Binding{TaskID: "2", RunID: "r2", UnitID: "u2", ApprovedDigest: plan.Digest, Epoch: 1},
			Plan:       plan,
			Writer:     writer,
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 2, RowsPerSec: 1000, Statement: 2 * time.Second, Receipt: 2 * time.Second},
			NextNumber: 1,
		}, hooks)
		if err != nil {
			t.Fatalf("NewRun composite UK failed: %v", err)
		}
		res, err := runner.Run(ctx)
		if err != nil || res.Reason != oak.ControlledExhausted || res.ConfirmedRows != 4 || res.Batches != 2 {
			t.Fatalf("Run composite UK = (%+v, %v), want exhausted 4 rows / 2 batches", res, err)
		}
		var remaining int
		if err := s.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM uk_composite").Scan(&remaining); err != nil || remaining != 41 {
			t.Fatalf("remaining composite UK rows = (%d, %v), want 41", remaining, err)
		}
	})

	// 5. Empty (0-row) non-partitioned InnoDB tables: Plan and Run must succeed with exact 0.
	execAdmin(`CREATE TABLE pk_empty (
		id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
		created_at DATETIME NOT NULL,
		KEY idx_created (created_at)
	) ENGINE=InnoDB`)
	execAdmin(`CREATE TABLE uk_empty (
		biz_id BIGINT UNSIGNED NOT NULL,
		created_at DATETIME NOT NULL,
		UNIQUE KEY uk_biz (biz_id),
		KEY idx_created (created_at)
	) ENGINE=InnoDB`)
	for _, tc := range []struct {
		name     string
		table    string
		keyIndex string
	}{
		{"empty_pk_plan_and_run", "pk_empty", ""},
		{"empty_uk_plan_and_run", "uk_empty", "uk_biz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := s.connect(t, "root", s.target.Schema)
			target := s.target
			target.Table = tc.table
			spec := Spec{Target: target, Strategy: MySQLTime, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: tc.keyIndex}
			plan, err := eng.Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 2 * time.Second})
			if err != nil {
				t.Fatalf("Plan %s failed: %v", tc.table, err)
			}
			if plan.Count.State != "exact" || plan.Count.Rows != 0 {
				t.Fatalf("unexpected %s count: %+v", tc.table, plan.Count)
			}
			writer, err := eng.Acquire(ctx, conn, plan.Spec.Target, "lock-"+tc.table)
			if err != nil {
				t.Fatalf("Acquire %s failed: %v", tc.table, err)
			}
			defer func() { _ = eng.Release(ctx, conn, writer) }()
			runner, err := eng.NewRun(ctx, conn, MySQLRequest{
				Lag:        LagAdmission{Mode: LagConfirmedEmpty, EvidenceRef: "ev-empty", PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true},
				Binding:    Binding{TaskID: "empty", RunID: "r-" + tc.table, UnitID: "u-empty", ApprovedDigest: plan.Digest, Epoch: 1},
				Plan:       plan,
				Writer:     writer,
				Window:     Window{Unlimited: true},
				Remaining:  Limits{BatchSize: 2, RowsPerSec: 1000, Statement: 2 * time.Second, Receipt: 2 * time.Second},
				NextNumber: 1,
			}, MySQLHooks{
				BeforeBatch: func(context.Context, Batch) error { return nil },
				BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
					return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
				},
				AfterCommit: func(context.Context, Receipt) error { return nil },
			})
			if err != nil {
				t.Fatalf("NewRun %s failed: %v", tc.table, err)
			}
			res, err := runner.Run(ctx)
			if err != nil || res.Reason != oak.ControlledExhausted || res.ConfirmedRows != 0 || res.Batches != 0 {
				t.Fatalf("Run %s = (%+v, %v), want exhausted 0 rows / 0 batches", tc.table, res, err)
			}
		})
	}

	// 6. MySQL 8.0+ INVISIBLE unique key and time index rejections.
	t.Run("mysql8_invisible_indexes_rejected", func(t *testing.T) {
		var version string
		if err := s.admin.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(version, "8.") && !strings.HasPrefix(version, "9.") {
			t.Skipf("INVISIBLE indexes require MySQL 8.0+ (got %s)", version)
		}
		execAdmin(`CREATE TABLE pk_inv_uk (
			id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
			biz_id BIGINT UNSIGNED NOT NULL,
			created_at DATETIME NOT NULL,
			UNIQUE KEY uk_inv (biz_id) INVISIBLE,
			KEY idx_created (created_at)
		) ENGINE=InnoDB`)
		execAdmin(`CREATE TABLE uk_inv_time (
			biz_id BIGINT UNSIGNED NOT NULL,
			created_at DATETIME NOT NULL,
			UNIQUE KEY uk_biz (biz_id),
			KEY idx_created (created_at) INVISIBLE
		) ENGINE=InnoDB`)
		for _, tc := range []struct {
			table    string
			keyIndex string
		}{
			{"pk_inv_uk", "uk_inv"},
			{"uk_inv_time", "uk_biz"},
		} {
			conn := s.connect(t, "root", s.target.Schema)
			target := s.target
			target.Table = tc.table
			if _, err := eng.Plan(ctx, conn, Spec{Target: target, Strategy: MySQLTime, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: tc.keyIndex}, CountRequest{Cap: 100, Timeout: 2 * time.Second}); !errors.Is(err, ErrStructure) {
				t.Fatalf("table %s: err = %v, want ErrStructure", tc.table, err)
			}
		}
	})
}
