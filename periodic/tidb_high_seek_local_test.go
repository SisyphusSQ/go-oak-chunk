package periodic

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestTiDBHighSeekLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED, g VARCHAR(32), dt VARCHAR(32),x INT,KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	defer exec("DROP TABLE events")
	exec("INSERT INTO events VALUES (-7,NULL,'2025-12-01',1),(2,'m','2025-12-01',2),(20000002,'m','2026-02-01',0),(20000003,'m',NULL,1)")
	rows, err := c.QueryContext(ctx, "EXPLAIN SELECT /*+ MAX_EXECUTION_TIME(3000) */ id, g FROM events FORCE INDEX (`PRIMARY`) WHERE id >= ? ORDER BY id DESC LIMIT 1", int64(20000000))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	fields, dest := make([]sql.NullString, len(cols)), make([]any, len(cols))
	for i := range fields {
		dest[i] = &fields[i]
	}
	found := false
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(fields[0].String, "TableRangeScan") {
			for _, col := range fields {
				if strings.Contains(col.String, "range:[20000000,+inf]") && strings.Contains(col.String, "keep order:true") {
					found = true
				}
			}
		}
	}
	if rows.Err() != nil || rows.Close() != nil || !found {
		t.Fatal("missing ordered suffix scan", rows.Err())
	}
	spec := groupSpec()
	spec.TiDBScan.GroupDatePrefix = true
	spec.TiDBScan.SampleFromHigh = true
	spec.TiDBScan.RequestsPerSec = 1000
	e := TiDBEngine{CompactChecks: true}
	count := CountRequest{Cap: 20, Timeout: 5 * time.Second}
	v := TiDBPreview{HighReadTimeout: 3 * time.Second, ProbeHighGroup: true, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
	plan := func(hint string) TiDBPlan {
		t.Helper()
		v.HighKeyHint = hint
		p, err := e.PlanWithPreview(ctx, c, spec, count, v)
		if err != nil || p.Count.State != "exact" {
			t.Fatal(p.Count, err)
		}
		return p
	}
	baseline := plan("")
	if baseline.Index != "by_time" || baseline.Count.Rows != 2 {
		t.Fatal(baseline.Index, baseline.Count)
	}
	for _, hint := range []string{"20000003", "20000000", "-7", "40000000", "99999999999999999999999"} {
		p := plan(hint)
		extra := int64(0)
		if hint == "40000000" {
			extra++
		}
		if p.Digest != baseline.Digest || p.ScanStats.Requests != baseline.ScanStats.Requests+extra || string(p.HighKey[0]) != "20000003" {
			t.Fatal("changed or missing ceiling", p.ScanStats)
		}
		if b, err := json.Marshal(p); err != nil || strings.Contains(string(b), "HighKeyHint") {
			t.Fatal("serialized hint", err)
		}
	}
	exec("INSERT INTO events VALUES (50000001,'b','2024-01-01',1)")
	raised := plan("20000003")
	if string(raised.HighKey[0]) != "50000001" || raised.Count.Rows != 3 || raised.Digest == baseline.Digest {
		t.Fatal("missed new high")
	}
	exec("DELETE FROM events WHERE id>100")
	shrunk := plan("50000001")
	if string(shrunk.HighKey[0]) != "2" || shrunk.Count.Rows != 2 {
		t.Fatal("stale suffix hid lower handles")
	}
	exec("DELETE FROM events")
	empty := plan("50000001")
	if len(empty.HighKey) != 0 || empty.Count.Rows != 0 || empty.ScanStats.Requests != 2 {
		t.Fatal("unconfirmed empty", empty.ScanStats)
	}
	exec("INSERT INTO events VALUES (1,'b','2025-02-29',1),(2,'b','2025-01-01',1)")
	if _, err := e.PlanWithPreview(ctx, c, spec, count, v); !errors.Is(err, ErrTiDBISODate) {
		t.Fatal("accepted dirty date", err)
	}
}
