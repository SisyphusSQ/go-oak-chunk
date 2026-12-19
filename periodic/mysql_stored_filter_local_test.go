//go:build goc_mysql_local && (darwin || linux)

package periodic

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMySQLStoredFilterLocal(t *testing.T) {
	s := startLocal(t)
	ctx := context.Background()
	spec := s.table(t, "stored_filter", "BIGINT")
	localExec(t, s.admin, "ALTER TABLE stored_filter DROP INDEX idx_ts, ADD INDEX by_time(ts), ADD COLUMN active TINYINT(1) GENERATED ALWAYS AS (flag > 0) STORED")
	localExec(t, s.admin, "INSERT INTO stored_filter(id,tenant,ts,flag) VALUES (1,7,'2025-01-01',0),(2,7,'2025-01-01',1),(3,7,'2026-01-01',0),(4,7,'2025-01-01',-1),(5,7,'2025-01-01',0)")
	spec.Filters = []Filter{{Field: "active", Op: "=", ValueType: "integer", Values: []string{"0"}}}
	spec.RequireFullBatch = true
	p := s.plan(t, spec, 10)
	if p.Count.Rows != 3 {
		t.Fatal("incorrect filtered count", p.Count)
	}
	c, req := s.writer(t, p)
	var events localEvents
	out, err := localRunner(t, c, req, events.hooks()).Run(ctx)
	if err != nil || out.ConfirmedRows != 3 || len(events.receipts) != 2 || localInt(t, s.admin, "SELECT COUNT(*) FROM stored_filter") != 2 || localInt(t, s.admin, "SELECT COUNT(*) FROM stored_filter WHERE id IN (2,3)") != 2 {
		t.Fatal("stored filter or cutoff violated", out, err)
	}
	// Change the expression after planning and reading candidates. The write
	// transaction must fail before it requests a statement permit.
	localExec(t, s.admin, "INSERT INTO stored_filter(id,tenant,ts,flag) VALUES (6,7,'2025-01-01',0)")
	hooks := events.hooks()
	hooks.BeforeBatch = func(context.Context, Batch) error {
		localExec(t, s.admin, "ALTER TABLE stored_filter MODIFY COLUMN active TINYINT(1) GENERATED ALWAYS AS (flag < 0) STORED")
		return nil
	}
	hooks.BeforeStatement = func(context.Context, Batch) (StatementPermit, error) {
		t.Fatal("statement permit requested after expression change")
		return StatementPermit{}, ErrStructure
	}
	out, err = localRunner(t, c, req, hooks).Run(ctx)
	if err == nil || out.Effect != NoWrite || out.ConfirmedRows != 0 || localInt(t, s.admin, "SELECT COUNT(*) FROM stored_filter") != 3 {
		t.Fatal("stale plan executed", out, err)
	}
	if _, err = (MySQLEngine{}).NewRun(ctx, c, req, events.hooks()); err == nil {
		t.Fatal("accepted old plan after expression changed")
	}
	localExec(t, s.admin, "ALTER TABLE stored_filter DROP COLUMN active, ADD COLUMN active TINYINT(1) GENERATED ALWAYS AS (flag > 0) VIRTUAL")
	if _, err = (MySQLEngine{}).Plan(ctx, s.admin, spec, CountRequest{Cap: 10, Timeout: 3 * time.Second}); !errors.Is(err, ErrStructure) {
		t.Fatal("virtual filter admitted", err)
	}
}
