//go:build goc_mysql_local && (darwin || linux)

package periodic

import (
	"context"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

// A private server exercises real MySQL collation, fractional time, the
// high watermark, sparse misses, receipt persistence and restart.
func TestBoundedUUIDLocal(t *testing.T) {
	s := startLocal(t)
	ctx := context.Background()
	var engine PrimaryEngine
	def, coll := " DEFAULT (uuid())", "utf8mb4_0900_ai_ci"
	if localInt(t, s.admin, "SELECT VERSION() LIKE '5.%'") == 1 {
		def, coll = "", "utf8mb4_general_ci"
	}
	for _, cover := range []bool{true, false} {
		name, index, ddl := "uuid_only", "PRIMARY", ""
		if cover {
			name, index, ddl = "events_by_tenant", "idx_tenant_created_at", ", KEY idx_tenant_created_at (tenant_id,created_at)"
		}
		t.Run(name, func(t *testing.T) {
			localExec(t, s.admin, "CREATE TABLE "+name+" (id CHAR(36) NOT NULL"+def+", tenant_id CHAR(36) NOT NULL, created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), payload MEDIUMTEXT, PRIMARY KEY(id)"+ddl+") ENGINE=InnoDB CHARSET=utf8mb4 COLLATE="+coll)
			// Sorted id order differs from byte order. The next tenant resets time.
			localExec(t, s.admin, "INSERT INTO "+name+" (id,tenant_id,created_at) VALUES ('','a','2027-01-01'),('a','a','2028-01-01'),('B','b','2024-01-01 00:00:00.123456'),('c','b','2024-01-01 00:00:00.123456'),('d','c','2023-01-01'),('e','c','2027-01-01')")
			target := s.target
			target.Table = name
			spec := Spec{Target: target, Strategy: MySQLPrimary, TimeColumn: "created_at", CutoffUTC: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), RequireFullBatch: true}
			if _, err := engine.PlanForScan(ctx, s.admin, spec, 5*time.Second); !errors.Is(err, ErrStructure) {
				t.Fatal("legacy integer scan admitted UUID", err)
			}
			spec.BoundedScan = true
			p, err := engine.Plan(ctx, s.admin, spec, CountRequest{Cap: 2, Timeout: 5 * time.Second})
			if err != nil || p.Count.Rows != 3 || p.Count.State != "at_least" || p.Index != index {
				t.Fatalf("plan index=%s count=%+v err=%v", p.Index, p.Count, err)
			}
			if cover {
				filtered := spec
				filtered.Filters = []Filter{{Field: "tenant_id", Op: "=", ValueType: "string", Values: []string{"b"}}}
				plan, err := engine.Plan(ctx, s.admin, filtered, CountRequest{Cap: 10, Timeout: 5 * time.Second})
				if err != nil || plan.Index != index || plan.Count.Rows != 2 || plan.Count.State != "exact" {
					t.Fatal("covered filter", err)
				}
				filtered.Filters = []Filter{{Field: "payload", Op: "IS NULL"}}
				plan, err = engine.Plan(ctx, s.admin, filtered, CountRequest{Cap: 10, Timeout: 5 * time.Second})
				if err != nil || plan.Index != "PRIMARY" || plan.Count.Rows != 3 {
					t.Fatal("uncovered filter", err)
				}
			}
			c, m := s.writer(t, p)
			defer func() {
				if err := engine.Release(ctx, c, m.Writer); err != nil {
					t.Error(err)
				}
			}()
			req := PrimaryRequest{MySQLRequest: m, Scan: PrimaryLimits{Span: 2, Rows: 20, Duration: time.Minute}}
			var saved PrimaryCursor
			var events localEvents
			var misses int
			h := PrimaryHooks{MySQLHooks: events.hooks(), Save: func(_ context.Context, e PrimaryEvent) error {
				if e.Phase == PrimaryAdvance {
					misses++
				}
				saved = e.Cursor
				return nil
			}}
			ack := h.AfterCommit
			h.AfterCommit = func(ctx context.Context, r Receipt) error {
				ev, ok := PrimaryProgress(ctx)
				if !ok || !saved.Pending || ev.Cursor.Pending {
					t.Fatal("unfenced receipt")
				}
				saved = ev.Cursor
				return ack(ctx, r)
			}
			run := func() (Result, error) {
				r, err := engine.NewPacedRun(ctx, c, req, h, 10000)
				if err != nil {
					return Result{}, err
				}
				return r.Run(ctx)
			}
			n := int64(2)
			req.Remaining.Rows = &n
			req.EnforceTotalBudget = true
			if out, err := run(); !errors.Is(err, ErrPrimaryMaxRows) || out.CommittedRows != 0 || len(events.order) > 0 {
				t.Fatal("breaker", out.Reason, err)
			}
			req.EnforceTotalBudget = false
			if out, err := run(); err != nil || out.ConfirmedRows != 2 || misses != 1 || saved.Scanned != 4 || saved.Complete {
				t.Fatal("first page", out.Reason, err, misses, saved.Scanned)
			}
			localExec(t, s.admin, "INSERT INTO "+name+" (id,tenant_id,created_at) VALUES ('z','z','2020-01-01')")
			if cover {
				// Delete the original upper endpoint. New suffix rows must
				// never be treated as candidates even when they are expired.
				localExec(t, s.admin, "DELETE FROM "+name+" WHERE id='e'")
			}
			cp := saved
			req.NextNumber = cp.Number + 1
			req.Confirmed = cp.Confirmed
			req.Checkpoint = &cp
			cp.After += "!"
			if _, err := run(); !errors.Is(err, ErrCursor) {
				t.Fatal("bad cursor", err)
			}
			cp = saved
			if out, err := run(); err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 3 || !saved.Complete || saved.Scanned != 6 {
				t.Fatal("resume", out.Reason, err, saved.Scanned)
			}
			want := int64(4)
			if cover {
				want = 3
			}
			if localInt(t, s.admin, "SELECT COUNT(*) FROM "+name+" WHERE id IN ('','a','e','z')") != want || localInt(t, s.admin, "SELECT COUNT(*) FROM "+name) != want {
				t.Fatal("wrong remaining rows")
			}
			// The first two UUIDs have identical tenant and time. Modify one
			// after selection. Strict deletion must roll back both rows.
			localExec(t, s.admin, "DELETE FROM "+name)
			localExec(t, s.admin, "INSERT INTO "+name+" (id,tenant_id,created_at) VALUES ('00000000-0000-4000-8000-000000000001','a','2025-01-01'),('00000000-0000-4000-8000-000000000002','a','2025-01-01'),('00000000-0000-4000-8000-000000000003','a','2025-01-01')")
			req.Checkpoint = nil
			req.NextNumber, req.Confirmed = 1, 0
			events = localEvents{}
			h.BeforeBatch = func(context.Context, Batch) error {
				localExec(t, s.admin, "UPDATE "+name+" SET created_at='2027-01-01' WHERE id='00000000-0000-4000-8000-000000000001'")
				return nil
			}
			if out, err := run(); !errors.Is(err, ErrPartialBatch) || out.Effect != RolledBack || len(events.receipts) != 0 || localInt(t, s.admin, "SELECT COUNT(*) FROM "+name) != 3 {
				t.Fatal("predicate recheck", out.Reason, err)
			}
			// A tie across a page boundary must still reach the third UUID.
			localExec(t, s.admin, "UPDATE "+name+" SET created_at='2025-01-01'")
			h.BeforeBatch = events.hooks().BeforeBatch
			n = 3
			if out, err := run(); err != nil || out.ConfirmedRows != 3 || !saved.Complete || localInt(t, s.admin, "SELECT COUNT(*) FROM "+name) != 0 {
				t.Fatal("tie pagination", out.Reason, err, saved.Scanned)
			}
			if cover {
				localExec(t, s.admin, "ALTER TABLE "+name+" DROP INDEX "+index)
				if _, err := run(); !errors.Is(err, ErrPlan) {
					t.Fatal("index drift", err)
				}
			}
		})
	}
}
