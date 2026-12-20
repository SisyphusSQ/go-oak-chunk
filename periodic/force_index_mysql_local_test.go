//go:build goc_mysql_local

package periodic

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestForceIndexMySQLLocal(t *testing.T) {
	srv := startLocal(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	admin := srv.admin
	var version string
	if err := admin.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	isMySQL8 := strings.HasPrefix(version, "8.0.")
	makeSpec := func(tbl string) Spec {
		target := srv.target
		target.Table = tbl
		return Spec{
			Target:     target,
			Strategy:   MySQLTime,
			TimeColumn: "ts",
			CutoffUTC:  time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
		}
	}

	t.Run("mysql_time_force_index_and_zero_regression", func(t *testing.T) {
		localExec(t, admin, `CREATE TABLE fi_time (
			id BIGINT NOT NULL PRIMARY KEY,
			ts DATETIME NOT NULL,
			tenant_id INT NOT NULL,
			KEY idx_a_ts (ts, id),
			KEY idx_z_ts (ts),
			KEY idx_wrong (tenant_id, ts),
			KEY idx_prefix_ts (ts, id)
		) ENGINE=InnoDB`)
		localExec(t, admin, `CREATE TABLE fi_prefix (
			id BIGINT NOT NULL PRIMARY KEY,
			code VARCHAR(32) NOT NULL,
			ts DATETIME NOT NULL,
			KEY idx_ts_code (ts, code(8)),
			KEY idx_ts_ok (ts)
		) ENGINE=InnoDB`)
		if isMySQL8 {
			localExec(t, admin, `ALTER TABLE fi_time ADD KEY idx_invis (ts) INVISIBLE`)
		}
		for i := 1; i <= 54; i++ {
			ts := "2026-01-10 00:00:00"
			if i > 4 {
				ts = "2026-03-01 00:00:00"
			}
			localExec(t, admin, "INSERT INTO fi_time VALUES (?, ?, 1)", i, ts)
			if i <= 5 {
				localExec(t, admin, "INSERT INTO fi_prefix VALUES (?, ?, ?)", i, "abcdefgh", ts)
			}
		}
		localExec(t, admin, "ANALYZE TABLE fi_time, fi_prefix")

		autoSpec := makeSpec("fi_time")
		autoPlan := srv.plan(t, autoSpec, 100)
		if autoPlan.Index != "idx_a_ts" {
			t.Fatalf("auto choice = %q, want idx_a_ts", autoPlan.Index)
		}

		// Explicit ForceIndex selects idx_z_ts and alters Shape/Digest.
		forcedSpec := autoSpec
		forcedSpec.ForceIndex = "idx_z_ts"
		forcedPlan := srv.plan(t, forcedSpec, 100)
		if forcedPlan.Index != "idx_z_ts" || forcedPlan.Spec.ForceIndex != "idx_z_ts" {
			t.Fatalf("forced plan index = %q spec=%q, want idx_z_ts", forcedPlan.Index, forcedPlan.Spec.ForceIndex)
		}
		if forcedPlan.Shape == autoPlan.Shape || forcedPlan.Digest == autoPlan.Digest {
			t.Fatal("forced plan Shape/Digest did not differ from auto plan")
		}

		conn, req := srv.writer(t, forcedPlan)
		defer conn.Close()
		key, _, _ := localPageExplain(t, conn, forcedPlan, nil)
		if key != "idx_z_ts" {
			t.Fatalf("EXPLAIN key = %q, want idx_z_ts", key)
		}
		req.Remaining.BatchSize = 2
		ev := &localEvents{}
		r := localRunner(t, conn, req, ev.hooks())
		res, err := r.Run(ctx)
		if err != nil {
			q, args, _ := forcedPlan.pageSelect(res.DurableCursor, 2)
			fields, ferr := runExplainRow(ctx, conn, q, args)
			t.Fatalf("forced Run: %v (confirmed=%d last=%v explainErr=%v fields=%v q=%s)", err, res.ConfirmedRows, res.DurableCursor, ferr, fields, q)
		}
		if res.ConfirmedRows != 4 {
			t.Fatalf("forced ConfirmedRows = %d, want 4", res.ConfirmedRows)
		}
		if got := localInt(t, admin, "SELECT COUNT(*) FROM fi_time"); got != 50 {
			t.Fatalf("remaining rows = %d, want 50", got)
		}

		// Unqualified ForceIndex fails closed with ErrStructure.
		badCases := []struct {
			tbl, idx string
		}{
			{"fi_time", "idx_missing"},
			{"fi_time", "IDX_Z_TS"},
			{"fi_time", "idx_wrong"},
			{"fi_prefix", "idx_ts_code"},
		}
		if isMySQL8 {
			badCases = append(badCases, struct{ tbl, idx string }{"fi_time", "idx_invis"})
		}
		for _, tc := range badCases {
			sp := makeSpec(tc.tbl)
			sp.ForceIndex = tc.idx
			if _, err := (MySQLEngine{}).Plan(ctx, admin, sp, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
				t.Fatalf("bad ForceIndex %s.%s: got %v, want ErrStructure", tc.tbl, tc.idx, err)
			}
		}

		// PRIMARY and MySQLPrimary reject ForceIndex with ErrPlan.
		primIdx := autoSpec
		primIdx.ForceIndex = "PRIMARY"
		if _, err := (MySQLEngine{}).Plan(ctx, admin, primIdx, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrPlan) {
			t.Fatalf("PRIMARY ForceIndex: got %v, want ErrPlan", err)
		}
		primStrat := autoSpec
		primStrat.Strategy = MySQLPrimary
		primStrat.ForceIndex = "idx_z_ts"
		if _, err := (PrimaryEngine{}).Plan(ctx, admin, primStrat, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrPlan) {
			t.Fatalf("MySQLPrimary ForceIndex: got %v, want ErrPlan", err)
		}
	})

	t.Run("mysql_partition_force_index", func(t *testing.T) {
		localExec(t, admin, `CREATE TABLE fi_part (
			id BIGINT NOT NULL,
			ts DATETIME NOT NULL,
			tenant_id INT NOT NULL,
			PRIMARY KEY (id, ts),
			KEY idx_a_ts (ts, id),
			KEY idx_z_ts (ts),
			KEY idx_wrong (tenant_id, ts)
		) ENGINE=InnoDB PARTITION BY RANGE COLUMNS(ts) (
			PARTITION p202601 VALUES LESS THAN ('2026-02-01'),
			PARTITION p202602 VALUES LESS THAN ('2026-03-01')
		)`)
		localExec(t, admin, `INSERT INTO fi_part VALUES
			(1,'2026-01-05 00:00:00',1),
			(2,'2026-01-10 00:00:00',1),
			(3,'2026-02-10 00:00:00',1)`)
		localExec(t, admin, "ANALYZE TABLE fi_part")

		autoSpec := makeSpec("fi_part")
		autoSpec.Strategy = MySQLPartition
		autoPlan, err := (MySQLPartitionEngine{}).Plan(ctx, admin, autoSpec, CountRequest{Cap: 100, Timeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("auto partition Plan: %v", err)
		}
		if autoPlan.Index != "idx_a_ts" {
			t.Fatalf("auto partition index = %q, want idx_a_ts", autoPlan.Index)
		}

		forcedSpec := autoSpec
		forcedSpec.ForceIndex = "idx_z_ts"
		forcedPlan, err := (MySQLPartitionEngine{}).Plan(ctx, admin, forcedSpec, CountRequest{Cap: 100, Timeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("forced partition Plan: %v", err)
		}
		if forcedPlan.Index != "idx_z_ts" || forcedPlan.Shape == autoPlan.Shape || forcedPlan.Digest == autoPlan.Digest {
			t.Fatalf("forced partition plan unexpected: index=%q sameShape=%v", forcedPlan.Index, forcedPlan.Shape == autoPlan.Shape)
		}

		badSpec := autoSpec
		badSpec.ForceIndex = "idx_wrong"
		if _, err := (MySQLPartitionEngine{}).Plan(ctx, admin, badSpec, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("forced partition wrong order: got %v, want ErrStructure", err)
		}
	})
}
