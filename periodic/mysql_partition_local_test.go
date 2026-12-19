//go:build goc_mysql_local && (darwin || linux)

package periodic

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestMySQLPartitionLocal(t *testing.T) {
	s := startLocal(t)
	localExec(t, s.admin, "CREATE USER 'part_cleaner'@'localhost'")
	localExec(t, s.admin, "GRANT SELECT, TRIGGER, PROCESS ON *.* TO 'part_cleaner'@'localhost'")
	localExec(t, s.admin, "GRANT DELETE ON goc_local.* TO 'part_cleaner'@'localhost'")
	localExec(t, s.admin, "FLUSH PRIVILEGES")

	ctx := context.Background()
	var eng MySQLPartitionEngine
	cutoff := time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC)

	t.Run("range_partition_paged_delete_and_resume_takeover", func(t *testing.T) {
		localExec(t, s.admin, `CREATE TABLE part_events (
			id BIGINT NOT NULL,
			created_at DATETIME NOT NULL,
			payload VARCHAR(32) NOT NULL DEFAULT '',
			PRIMARY KEY (id, created_at),
			KEY idx_ts (created_at)
		) ENGINE=InnoDB
		PARTITION BY RANGE (TO_DAYS(created_at)) (
			PARTITION p202601 VALUES LESS THAN (TO_DAYS('2026-02-01')),
			PARTITION p202602 VALUES LESS THAN (TO_DAYS('2026-03-01')),
			PARTITION p202603 VALUES LESS THAN (TO_DAYS('2026-04-01'))
		)`)
		// 5 eligible rows in p202601, 4 eligible + 2 retained in p202602, 2 retained in p202603 (pruned!)
		for i := 1; i <= 5; i++ {
			localExec(t, s.admin, "INSERT INTO part_events (id, created_at) VALUES (?, ?)", i, fmt.Sprintf("2026-01-%02d 10:00:00", i))
		}
		for i := 1; i <= 4; i++ {
			localExec(t, s.admin, "INSERT INTO part_events (id, created_at) VALUES (?, ?)", 100+i, fmt.Sprintf("2026-02-%02d 10:00:00", i))
		}
		localExec(t, s.admin, "INSERT INTO part_events (id, created_at) VALUES (201, '2026-02-20 00:00:00'), (202, '2026-02-25 00:00:00')")
		localExec(t, s.admin, "INSERT INTO part_events (id, created_at) VALUES (301, '2026-03-05 00:00:00'), (302, '2026-03-10 00:00:00')")

		w1Conn := s.connect(t, "part_cleaner", s.target.Schema)
		target := s.target
		target.Table = "part_events"
		spec := Spec{
			RequireFullBatch: true,
			Target:           target,
			Strategy:         MySQLPartition,
			TimeColumn:       "created_at",
			CutoffUTC:        cutoff,
		}
		plan, err := eng.Plan(ctx, w1Conn, spec, CountRequest{Cap: 100, Timeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("Plan failed: %v", err)
		}
		if len(plan.Partitions) != 3 || plan.Partitions[0] != "p202601" || plan.Partitions[1] != "p202602" || plan.Partitions[2] != "p202603" {
			t.Fatalf("unexpected partitions: %v", plan.Partitions)
		}
		if plan.Count.State != "exact" || plan.Count.Rows != 9 {
			t.Fatalf("expected exact count 9, got %+v", plan.Count)
		}

		// Run 1: budget 7 rows (exhausts p202601 [5 rows in 3 batches] + 2 rows of p202602 [1 batch])
		writer1, err := eng.Acquire(ctx, w1Conn, plan.Spec.Target, "part-lock-1")
		if err != nil {
			t.Fatalf("Acquire writer1 failed: %v", err)
		}
		budget1 := int64(7)
		var durableCursors map[string]Cursor
		durableCursors = map[string]Cursor{}
		var receipts1 int
		hooks1 := MySQLHooks{
			BeforeBatch: func(context.Context, Batch) error { return nil },
			BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
				return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
			},
			AfterCommit: func(_ context.Context, r Receipt) error {
				receipts1++
				durableCursors[r.Batch.Next.Partition] = copyCursor(r.Batch.Next)
				return nil
			},
		}
		req1 := MySQLPartitionRequest{
			Lag: LagAdmission{
				Mode:              LagConfirmedEmpty,
				EvidenceRef:       "e1",
				PolicyEnabled:     true,
				InventoryVerified: true,
				AllowEmpty:        true,
			},
			Binding: Binding{
				TaskID:         "t1",
				RunID:          "r1",
				UnitID:         "u1",
				ApprovedDigest: plan.Digest,
				Epoch:          1,
			},
			Plan:   plan,
			Writer: writer1,
			Window: Window{Unlimited: true},
			Remaining: Limits{
				BatchSize:  2,
				RowsPerSec: 1000,
				Rows:       &budget1,
				Statement:  5 * time.Second,
				Receipt:    5 * time.Second,
			},
			NextNumber: 1,
		}
		runner1, err := eng.NewRun(ctx, w1Conn, req1, hooks1)
		if err != nil {
			t.Fatalf("NewRun 1 failed: %v", err)
		}
		res1, err := runner1.Run(ctx)
		if err != nil {
			t.Fatalf("Run 1 failed: %v", err)
		}
		if res1.Reason != oak.ControlledBudgetReached || res1.ConfirmedRows != 7 || receipts1 != 4 {
			t.Fatalf("unexpected res1: reason=%v confirmed=%d receipts=%d", res1.Reason, res1.ConfirmedRows, receipts1)
		}
		if len(res1.Cursors) != 2 || res1.Cursors["p202601"].Partition != "p202601" || res1.Cursors["p202602"].Partition != "p202602" {
			t.Fatalf("unexpected res1 cursors: %+v", res1.Cursors)
		}
		if err := eng.Release(ctx, w1Conn, writer1); err != nil {
			t.Fatalf("Release writer1 failed: %v", err)
		}
		// Close w1Conn so VerifyStopped proves prior writer is gone.
		if err := w1Conn.Close(); err != nil {
			t.Fatalf("close w1Conn: %v", err)
		}

		// Observer verifies writer1 stopped before takeover.
		obsConn := s.connect(t, "part_cleaner", s.target.Schema)
		proof, err := eng.VerifyStopped(ctx, obsConn, Prior{Binding: req1.Binding, Writers: []Session{writer1}})
		if err != nil || proof.State != "stopped" {
			t.Fatalf("VerifyStopped failed: state=%q err=%v proof=%+v", proof.State, err, proof)
		}

		// Run 2 (takeover): resume from durableCursors and finish remaining 2 rows in p202602.
		w2Conn := s.connect(t, "part_cleaner", s.target.Schema)
		writer2, err := eng.Acquire(ctx, w2Conn, plan.Spec.Target, "part-lock-1")
		if err != nil {
			t.Fatalf("Acquire writer2 failed: %v", err)
		}
		req2 := req1
		req2.Writer = writer2
		req2.Remaining.Rows = nil
		req2.Resume = durableCursors
		req2.NextNumber = res1.DurableCursor.Number + 1
		req2.Confirmed = res1.ConfirmedRows
		runner2, err := eng.NewRun(ctx, w2Conn, req2, hooks1)
		if err != nil {
			t.Fatalf("NewRun 2 failed: %v", err)
		}
		res2, err := runner2.Run(ctx)
		if err != nil {
			t.Fatalf("Run 2 failed: %v", err)
		}
		if res2.Reason != oak.ControlledExhausted || res2.ConfirmedRows != 9 {
			t.Fatalf("unexpected res2: reason=%v confirmed=%d", res2.Reason, res2.ConfirmedRows)
		}
		if err := eng.Release(ctx, w2Conn, writer2); err != nil {
			t.Fatalf("Release writer2 failed: %v", err)
		}

		var remaining int
		if err := s.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM part_events").Scan(&remaining); err != nil || remaining != 4 {
			t.Fatalf("expected 4 retained rows, got %d (err=%v)", remaining, err)
		}
	})

	t.Run("list_partition_date_and_unix_bigint", func(t *testing.T) {
		localExec(t, s.admin, `CREATE TABLE part_list_unix (
			tenant_id INT NOT NULL,
			id BIGINT NOT NULL,
			ts_sec BIGINT NOT NULL,
			PRIMARY KEY (tenant_id, id),
			KEY idx_ts (ts_sec)
		) ENGINE=InnoDB
		PARTITION BY LIST (tenant_id) (
			PARTITION pt1 VALUES IN (1),
			PARTITION pt2 VALUES IN (2)
		)`)
		// cutoff = 2026-02-15 00:00:00 UTC
		oldTS := cutoff.Add(-48 * time.Hour).Unix()
		newTS := cutoff.Add(48 * time.Hour).Unix()
		localExec(t, s.admin, "INSERT INTO part_list_unix VALUES (1, 1, ?), (1, 2, ?), (1, 3, 0), (1, 4, ?)", oldTS, oldTS+10, newTS)
		localExec(t, s.admin, "INSERT INTO part_list_unix VALUES (2, 1, ?), (2, 2, ?)", oldTS+5, newTS)

		conn := s.connect(t, "part_cleaner", s.target.Schema)
		localExec(t, conn, "SET time_zone = '+08:00'")
		target := s.target
		target.Table = "part_list_unix"
		target.TimeRule = UnixSeconds
		spec := Spec{
			RequireFullBatch: true,
			Target:           target,
			Strategy:         MySQLPartition,
			TimeColumn:       "ts_sec",
			CutoffUTC:        cutoff,
		}
		plan, err := eng.Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("Plan unix list failed: %v", err)
		}
		if plan.Count.Rows != 3 {
			t.Fatalf("expected 3 eligible positive unix rows, got %d", plan.Count.Rows)
		}
		writer, err := eng.Acquire(ctx, conn, plan.Spec.Target, "part-unix-lock")
		if err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}
		runner, err := eng.NewRun(ctx, conn, MySQLPartitionRequest{
			Lag:        LagAdmission{Mode: LagConfirmedEmpty, EvidenceRef: "e2", PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true},
			Binding:    Binding{TaskID: "t2", RunID: "r2", UnitID: "u2", ApprovedDigest: plan.Digest, Epoch: 1},
			Plan:       plan,
			Writer:     writer,
			Window:     Window{Unlimited: true},
			Remaining:  Limits{BatchSize: 2, RowsPerSec: 1000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
			NextNumber: 1,
		}, MySQLHooks{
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
		if err != nil || res.Reason != oak.ControlledExhausted || res.ConfirmedRows != 3 {
			t.Fatalf("unexpected unix run result: %+v err=%v", res, err)
		}
		_ = eng.Release(ctx, conn, writer)
		var rem int
		if err := s.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM part_list_unix").Scan(&rem); err != nil || rem != 3 {
			t.Fatalf("expected 3 retained rows (including ts=0), got %d (err=%v)", rem, err)
		}
	})

	t.Run("subpartitioned_table_rejected", func(t *testing.T) {
		localExec(t, s.admin, `CREATE TABLE subpart_events (
			id BIGINT NOT NULL,
			created_at DATETIME NOT NULL,
			PRIMARY KEY (id, created_at),
			KEY idx_ts (created_at)
		) ENGINE=InnoDB
		PARTITION BY RANGE (TO_DAYS(created_at))
		SUBPARTITION BY HASH (id) SUBPARTITIONS 2 (
			PARTITION p0 VALUES LESS THAN (TO_DAYS('2026-02-01')),
			PARTITION p1 VALUES LESS THAN (TO_DAYS('2026-03-01'))
		)`)
		conn := s.connect(t, "part_cleaner", s.target.Schema)
		target := s.target
		target.Table = "subpart_events"
		spec := Spec{
			RequireFullBatch: true,
			Target:           target,
			Strategy:         MySQLPartition,
			TimeColumn:       "created_at",
			CutoffUTC:        cutoff,
		}
		if _, err := eng.Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 5 * time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure for subpartitioned table, got %v", err)
		}
	})

	t.Run("live_drop_and_reorganize_partition_triggers_table_id_drift", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			table string
			ddl   string
		}{
			{
				name:  "drop_partition",
				table: "part_drift_drop",
				ddl:   "ALTER TABLE part_drift_drop DROP PARTITION p202603",
			},
			{
				name:  "reorganize_partition",
				table: "part_drift_reorg",
				ddl:   "ALTER TABLE part_drift_reorg REORGANIZE PARTITION p202603 INTO (PARTITION p202603a VALUES LESS THAN (TO_DAYS('2026-03-15')), PARTITION p202603b VALUES LESS THAN (TO_DAYS('2026-04-01')))",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				localExec(t, s.admin, fmt.Sprintf(`CREATE TABLE %s (
					id BIGINT NOT NULL,
					created_at DATETIME NOT NULL,
					PRIMARY KEY (id, created_at),
					KEY idx_ts (created_at)
				) ENGINE=InnoDB
				PARTITION BY RANGE (TO_DAYS(created_at)) (
					PARTITION p202601 VALUES LESS THAN (TO_DAYS('2026-02-01')),
					PARTITION p202602 VALUES LESS THAN (TO_DAYS('2026-03-01')),
					PARTITION p202603 VALUES LESS THAN (TO_DAYS('2026-04-01'))
				)`, tc.table))
				for i := 1; i <= 4; i++ {
					localExec(t, s.admin, fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tc.table), i, fmt.Sprintf("2026-01-%02d 00:00:00", i))
				}

				conn := s.connect(t, "part_cleaner", s.target.Schema)
				target := s.target
				target.Table = tc.table
				spec := Spec{
					RequireFullBatch: true,
					Target:           target,
					Strategy:         MySQLPartition,
					TimeColumn:       "created_at",
					CutoffUTC:        cutoff,
				}
				plan, err := eng.Plan(ctx, conn, spec, CountRequest{Cap: 100, Timeout: 5 * time.Second})
				if err != nil {
					t.Fatalf("Plan failed: %v", err)
				}
				writer, err := eng.Acquire(ctx, conn, plan.Spec.Target, "drift-lock-"+tc.name)
				if err != nil {
					t.Fatalf("Acquire failed: %v", err)
				}
				var ddlErr error
				var beforeStmtCalls int
				runner, err := eng.NewRun(ctx, conn, MySQLPartitionRequest{
					Lag:        LagAdmission{Mode: LagConfirmedEmpty, EvidenceRef: "ed", PolicyEnabled: true, InventoryVerified: true, AllowEmpty: true},
					Binding:    Binding{TaskID: "td", RunID: "rd", UnitID: "ud", ApprovedDigest: plan.Digest, Epoch: 1},
					Plan:       plan,
					Writer:     writer,
					Window:     Window{Unlimited: true},
					Remaining:  Limits{BatchSize: 2, RowsPerSec: 1000, Statement: 5 * time.Second, Receipt: 5 * time.Second},
					NextNumber: 1,
				}, MySQLHooks{
					BeforeBatch: func(ctx context.Context, b Batch) error {
						if b.Number == 2 {
							_, ddlErr = s.admin.ExecContext(ctx, tc.ddl)
						}
						return nil
					},
					BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
						beforeStmtCalls++
						return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
					},
					AfterCommit: func(context.Context, Receipt) error { return nil },
				})
				if err != nil {
					t.Fatalf("NewRun failed: %v", err)
				}
				res, runErr := runner.Run(ctx)
				if ddlErr != nil {
					t.Fatalf("DDL injection failed: %v", ddlErr)
				}
				if !errors.Is(runErr, ErrIdentity) {
					t.Fatalf("expected ErrIdentity on %s, got %v (res=%+v)", tc.name, runErr, res)
				}
				if res.Effect != NoWrite || beforeStmtCalls != 1 || res.ConfirmedRows != 2 {
					t.Fatalf("expected fail-closed before batch 2 write: effect=%v beforeStmt=%d confirmed=%d", res.Effect, beforeStmtCalls, res.ConfirmedRows)
				}
				// Release fails because TableID drifted; discard connection as required.
				var rem int
				if err := s.admin.QueryRowContext(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s", tc.table)).Scan(&rem); err != nil || rem != 2 {
					t.Fatalf("expected 2 untouched rows after drift stop, got %d (err=%v)", rem, err)
				}
				_ = conn.Close()
			})
		}
	})
}

var _ = sql.ErrNoRows
