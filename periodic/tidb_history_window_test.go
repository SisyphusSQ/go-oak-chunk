package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestHistorySweep(t *testing.T) {
	cut := time.Date(2025, 12, 30, 0, 0, 0, 0, time.UTC)
	var h TiDBHistory
	var previous string
	passes := 0
	// Include a day change while the cold frontier is still moving.
	for i := 0; i < 240; i++ {
		now := cut.AddDate(0, 0, i/24)
		w, hit, err := h.selectWindow(now, func(w TiDBDateWindow) (bool, error) { return false, nil })
		if err != nil || hit || previous != "" && w.Before != previous || w.Start >= w.Before {
			t.Fatal(i, w)
		}
		previous = w.Start
		h = w.Next
		if w.Start == "" {
			passes++
		}
	}
	if passes < 2 {
		t.Fatal("no wrap")
	}
	retry := TiDBHistory{Before: "2025-01-03", ColdFirst: true, Narrow: true}
	_, narrow := retry.windows(cut)
	if narrow.Start != "2025-01-02" || narrow.Before != retry.Before {
		t.Fatal(narrow)
	}
	retry.ColdFirst = false
	for i := 0; i < 3; i++ {
		w, _, err := retry.selectWindow(cut, func(TiDBDateWindow) (bool, error) { return true, nil })
		if err != nil || !w.Next.Narrow || w.Next.Before != retry.Before || (i == 1) != (w.Start == narrow.Start) {
			t.Fatal(i, w, err)
		}
		retry = w.Next
	}
	h = TiDBHistory{}
	for i := 0; i < 8; i++ {
		w, hit, err := h.selectWindow(cut, func(w TiDBDateWindow) (bool, error) { return true, nil })
		if err != nil || !hit || w.contains("2025-12-30") || w.contains("2025-12-29") != (i%2 == 0) {
			t.Fatal(i, w)
		}
		h = w.Next
	}
	if _, _, err := h.selectWindow(cut, func(TiDBDateWindow) (bool, error) { return false, context.DeadlineExceeded }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestHistoryReadAhead(t *testing.T) {
	p := dateFixture(t)
	p.Index, p.Prefix = "gd", []string{"g", "ts"}
	p.GroupColumns = []TiDBGroupColumn{{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}}, {Column: p.Time}}
	p.HighKey = [][]byte{[]byte("99999")}
	p.Spec.TiDBScan.PageRows = 5000
	p.Spec.TiDBScan.RowsPerSec = 10000
	p.DateWindow = &TiDBDateWindow{Start: "2025-12-01", Before: "2025-12-02"}
	remaining := int64(20000)
	r := tidbRun{plan: p, dateAhead: &tidbDateAhead{}, limiter: newTiDBLimiter(p.Spec.TiDBScan, time.Second, nil), mysqlRun: &mysqlRun{req: MySQLRequest{Binding: Binding{RunID: "r"}, Remaining: Limits{BatchSize: 1000, Rows: &remaining, RowsPerSec: 3000}}}}
	row := func(n int) Cursor {
		v := tidbPosition{ordinal: 1, id: []byte(strconv.Itoa(n))}
		v.fields[0] = sql.NullString{String: "g", Valid: true}
		v.fields[1] = sql.NullString{String: "2025-12-01", Valid: true}
		return v.cursor()
	}
	page := make([]Cursor, 6000)
	for i := range page {
		page[i] = row(i + 1)
	}
	start := time.Now()
	r.trackDatePage(nil, page[:1000], 1000, start)
	after := r.dateAhead.expected
	if n, _ := r.dateReadSize(&after, 1000, start); n != 5000 {
		t.Fatal(n)
	}
	r.trackDatePage(&after, page[1000:], 1000, start)
	for i := 2; i <= 5; i++ {
		after = r.dateAhead.expected
		if after.Number != i || after.Confirmed != int64(i*1000) {
			t.Fatal("receipt advanced into tail")
		}
		_, tail := r.dateReadSize(&after, 1000, start)
		if len(tail) != (6-i)*1000 {
			t.Fatal(i, len(tail))
		}
		r.trackDatePage(&after, tail, 1000, start)
	}
	after = r.dateAhead.expected
	remaining = 8400
	if n, _ := r.dateReadSize(&after, 1000, start); n != 2000 {
		t.Fatal("remaining", n)
	}
}

func TestHistoryWindowLocal(t *testing.T) {
	c, db := isolatedTiDB(t)
	ctx := context.Background()
	e := TiDBEngine{CompactChecks: true}
	exec := func(s string) {
		if _, err := c.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(16),dt VARCHAR(32),x INT, KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	exec("INSERT INTO events VALUES (1,'a','2025-12-02',1),(2,'a','2026-01-02',2),(3,'a',NULL,3)")
	for i := 4; i <= 27; i++ {
		exec("INSERT INTO events VALUES (" + strconv.Itoa(i) + ",'a','2026-01-01'," + strconv.Itoa(i) + ")")
	}
	spec := groupSpec()
	cfg := spec.TiDBScan
	cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
	cfg.FirstPageReadTimeout, cfg.GroupReadTimeout = 5*time.Second, 5*time.Second
	cfg.RequestsPerSec = 1000
	history := TiDBHistory{}
	preview := TiDBPreview{History: &history, HighReadTimeout: 3 * time.Second, ProbeHighGroup: true, ProbeGroupDate: true, AllowDateIndex: true, ProbeDateIndex: true, ProbeFirstDate: true, FirstGroupReadTimeout: 8 * time.Second, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
	interrupt := true
	run := func() int64 {
		t.Helper()
		p, err := e.PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, preview)
		if err != nil || p.Index != "by_time" || p.DateWindow == nil || p.Fallback != "" {
			t.Fatal("plan", err, p.Index, p.Fallback, p.Count)
		}
		history = p.DateWindow.Next
		if p.Count.State == "window_empty" {
			return 0
		}
		raw, _ := json.Marshal(p)
		var copy TiDBPlan
		if err = json.Unmarshal(raw, &copy); err != nil {
			t.Fatal(err)
		}
		if d, err := copy.digest(); err != nil || d != p.Digest {
			t.Fatal("lost window", err)
		}
		copy.DateWindow.Before = "2027-01-01"
		if _, err := copy.digest(); err == nil {
			t.Fatal("unbounded plan")
		}
		writer, err := e.Acquire(ctx, c, p.Spec.Target, "local")
		if err != nil {
			t.Fatal(err)
		}
		quota := int64(1000)
		req := TiDBRequest{Plan: p, Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}, Writer: writer, NextNumber: 1, Window: Window{Unlimited: true}, Remaining: Limits{Rows: &quota, BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: 10 * time.Second}, UseFreshGroupReadTimeout: true, UseContinuedGroupReadTimeout: true, UseDateReadAhead: true, CombineDateChecks: true}
		f := newTiDBFixture(t)
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		ack := f.hooks.AfterCommit
		if interrupt {
			f.hooks.AfterCommit = func(op context.Context, rc Receipt) error {
				if err := ack(op, rc); err != nil {
					return err
				}
				if rc.Number == 2 {
					cancel()
				}
				return nil
			}
		}
		runner, err := e.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal("new", err)
		}
		result, err := runner.Run(runCtx)
		if interrupt {
			interrupt = false
			if a := runner.(*tidbRun).dateAhead; a == nil || len(a.tail) < 4 {
				t.Fatal("expected uncommitted prefetched rows at interruption")
			}
			if err == nil || result.ConfirmedRows != 4 || result.DurableCursor == nil || result.DurableCursor.Number != 2 || result.Effect == Unknown {
				t.Fatal("stop", err, result)
			}
			req.Confirmed, req.NextNumber, req.Resume = result.ConfirmedRows, 3, result.DurableCursor
			req.UseFreshGroupReadTimeout, req.UseContinuedGroupReadTimeout, req.UseDateReadAhead, req.CombineDateChecks = false, false, false, false
			quota -= result.ConfirmedRows
			req.Binding.Epoch++
			var data []byte
			data, err = json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			var resume TiDBRequest
			if err = json.Unmarshal(data, &resume); err != nil {
				t.Fatal(err)
			}
			if err = e.Release(ctx, c, writer); err != nil {
				t.Fatal(err)
			}
			db.SetMaxIdleConns(0)
			if err = c.Close(); err != nil {
				t.Fatal(err)
			}
			c, err = db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { c.Close() })
			resume.Writer, err = e.Acquire(ctx, c, p.Spec.Target, "next-local")
			if err != nil || resume.Writer.ConnectionID == writer.ConnectionID {
				t.Fatal("acquire", err)
			}
			f.hooks.AfterCommit = ack
			runner, err = e.NewRun(ctx, c, resume, f.hooks)
			if err != nil {
				t.Fatal("resume", err)
			}
			result, err = runner.Run(ctx)
		}
		if err != nil || result.Reason != oak.ControlledExhausted || result.ConfirmedRows != result.CommittedRows {
			t.Fatal(result.Reason, result.Phase, err)
		}
		return result.ConfirmedRows
	}
	if n := run(); n != 24 {
		t.Fatal("hot", n)
	}
	if n := run(); n != 0 {
		t.Fatal("cold", n)
	}
	exec("INSERT INTO events VALUES (99,'a','2025-12-31',1)")
	var deleted int64
	for i := 0; i < 120 && deleted != 2; i++ {
		deleted += run()
	}
	var got string
	if err := c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&got); err != nil || got != "2,3" || deleted != 2 {
		t.Fatal(got, deleted, err)
	}
	exec("ALTER TABLE events DROP INDEX by_time")
	if _, err := e.PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, preview); !errors.Is(err, ErrPlan) {
		t.Fatal("lost index allowed primary fallback", err)
	}
}

func TestHistoryDenseLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	engine := TiDBEngine{CompactChecks: true}
	exec := func(sql string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(16),dt VARCHAR(32),x INT, KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	spec := groupSpec()
	cfg := spec.TiDBScan
	cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
	cfg.FirstPageReadTimeout, cfg.GroupReadTimeout = 5*time.Second, 5*time.Second
	preview := TiDBPreview{HighReadTimeout: 3 * time.Second, ProbeHighGroup: true, ProbeGroupDate: true, FirstGroupReadTimeout: 8 * time.Second, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
	var previous int64
	for _, windowed := range []bool{false, true} {
		exec("TRUNCATE TABLE events")
		for j := 0; j < 12; j++ {
			var values []string
			for i := 1; i <= 1000; i++ {
				id := strconv.Itoa(j*1000 + i)
				values = append(values, "("+id+",'a','2026-01-01',-"+id+")")
			}
			exec("INSERT INTO events VALUES " + strings.Join(values, ","))
		}
		if windowed {
			preview.History = &TiDBHistory{}
		}
		p, err := engine.PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, preview)
		if err != nil || p.Index != "by_time" || (p.DateWindow != nil) != windowed {
			t.Fatal("preview", err, p.Index)
		}
		writer, err := engine.Acquire(ctx, c, p.Spec.Target, "local")
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{
			Plan: p, Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}, Writer: writer,
			NextNumber: 1, Window: Window{Unlimited: true},
			Remaining:                Limits{BatchSize: 1000, RowsPerSec: 3000, Statement: 5 * time.Second, Receipt: 10 * time.Second},
			UseFreshGroupReadTimeout: true, UseContinuedGroupReadTimeout: true, UseDateReadAhead: true, CombineDateChecks: true,
		}
		f := newTiDBFixture(t)
		var stats TiDBScanStats
		f.hooks.OnScan = func(s TiDBScanStats) { stats = s }
		ack := f.hooks.AfterCommit
		writes := 0
		f.hooks.AfterCommit = func(ctx context.Context, rc Receipt) error {
			if rc.AffectedRows != 0 {
				if rc.AffectedRows != 1000 || rc.Batch.Limit != 1000 {
					t.Fatal("write size", rc.AffectedRows)
				}
				writes++
			}
			return ack(ctx, rc)
		}
		runner, err := engine.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		out, err := runner.Run(ctx)
		t.Logf("window=%t requests=%d writes=%d rows=%d elapsed=%s", windowed, stats.Requests, writes, out.ConfirmedRows, time.Since(start))
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 12000 || writes != 12 || f.receipts != out.Batches || stats.Timeouts != 0 {
			t.Fatal(err, out.Reason, stats)
		}
		if windowed && stats.Requests >= previous {
			t.Fatal("no request reduction", previous, stats.Requests)
		}
		previous = stats.Requests
	}
}

func TestHistoryDateIndexWindowValidation(t *testing.T) {
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"ts"}
	p.GroupColumns = []TiDBGroupColumn{{Column: p.Time}}
	p.HighKey = [][]byte{[]byte("99999")}
	if !p.UsesDateIndex() {
		t.Fatal("expected date index plan")
	}
	cutoff := tidbCutoff(p.Plan)
	cut, err := time.Parse(time.DateOnly, cutoff)
	if err != nil {
		t.Fatal(err)
	}
	prevDay := cut.AddDate(0, 0, -1).Format(time.DateOnly)
	nextDay := cut.AddDate(0, 0, 1).Format(time.DateOnly)
	hot := TiDBDateWindow{Start: prevDay, Before: cutoff}
	if !hot.valid(p) {
		t.Fatal("expected valid hot window on date index")
	}
	coldOpen := TiDBDateWindow{Start: "", Before: "2025-12-01"}
	if !coldOpen.valid(p) {
		t.Fatal("expected valid open-ended cold window on date index")
	}
	for name, bad := range map[string]TiDBDateWindow{
		"after-cutoff": {Start: cutoff, Before: nextDay},
		"inverted":     {Start: cutoff, Before: cutoff},
		"bad-next":     {Start: "2025-12-01", Before: "2025-12-15", Next: TiDBHistory{Before: nextDay}},
	} {
		if bad.valid(p) {
			t.Fatalf("%s unexpectedly accepted", name)
		}
	}
	withFilter := p
	withFilter.Spec.Filters = []Filter{{Field: "x", Op: "=", ValueType: "int", Values: []string{"1"}}}
	if hot.valid(withFilter) {
		t.Fatal("filtered date index must not accept DateWindow")
	}

	p.DateWindow = &hot
	q := p.dateIndexPage(tidbPosition{ordinal: 1}, 500, int64(99999), true)
	if !strings.Contains(q.stmt, "`ts` >= ? AND `ts` < ? AND `id` <= ? ORDER BY `ts` LIMIT ?") || q.lower != `["`+prevDay+`","`+cutoff+`")` {
		t.Fatalf("unexpected bounded query: %s lower=%s", q.stmt, q.lower)
	}
	p.DateWindow = &coldOpen
	qOpen := p.dateIndexPage(tidbPosition{ordinal: 1}, 500, int64(99999), true)
	if strings.Contains(qOpen.stmt, "`ts` >= ?") || qOpen.lower != `[-inf,"2025-12-01")` {
		t.Fatalf("unexpected open query: %s lower=%s", qOpen.stmt, qOpen.lower)
	}

	p.DateWindow = &hot
	pos := tidbPosition{ordinal: 1, id: []byte("10")}
	pos.fields[1] = sql.NullString{String: prevDay, Valid: true}
	_, scope, err := p.lockScope([]Cursor{pos.cursor()})
	if err != nil || scope.window != p.DateWindow {
		t.Fatalf("expected lockScope to propagate DateWindow, err=%v scope=%+v", err, scope)
	}
	outPos := tidbPosition{ordinal: 1, id: []byte("11")}
	outPos.fields[1] = sql.NullString{String: "2025-12-01", Valid: true}
	if _, _, err := p.lockScope([]Cursor{outPos.cursor()}); !errors.Is(err, ErrCandidate) {
		t.Fatalf("expected out-of-window cursor rejection, got %v", err)
	}
}

func TestHistoryDateIndexWindowLocal(t *testing.T) {
	c, db := isolatedTiDB(t)
	ctx := context.Background()
	e := TiDBEngine{CompactChecks: true}
	exec := func(s string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED, dt VARCHAR(32), x INT, KEY by_time(dt, x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	exec("INSERT INTO events VALUES (1,'2025-12-02',1),(2,'2026-01-02',2),(3,NULL,3)")
	for i := 4; i <= 27; i++ {
		exec("INSERT INTO events VALUES (" + strconv.Itoa(i) + ",'2026-01-01'," + strconv.Itoa(i) + ")")
	}
	spec := groupSpec()
	cfg := spec.TiDBScan
	cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
	cfg.FirstPageReadTimeout, cfg.GroupReadTimeout = 5*time.Second, 5*time.Second
	cfg.RequestsPerSec = 1000
	history := TiDBHistory{}
	preview := TiDBPreview{
		History:               &history,
		HighReadTimeout:       3 * time.Second,
		ProbeHighGroup:        true,
		ProbeGroupDate:        true,
		AllowDateIndex:        true,
		ProbeDateIndex:        true,
		ProbeFirstDate:        true,
		FirstGroupReadTimeout: 8 * time.Second,
		VerifyISO:             func(context.Context, TiDBISOCheck) (bool, error) { return true, nil },
	}
	interrupt := true
	driftOnce := true
	run := func() int64 {
		t.Helper()
		p, err := e.PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, preview)
		if err != nil || !p.UsesDateIndex() || p.Index != "by_time" || p.DateWindow == nil || p.Fallback != "" {
			t.Fatal("plan", err, p.Index, p.UsesDateIndex(), p.Fallback, p.Count)
		}
		history = p.DateWindow.Next
		if p.Count.State == "window_empty" {
			return 0
		}
		raw, _ := json.Marshal(p)
		var cloned TiDBPlan
		if err = json.Unmarshal(raw, &cloned); err != nil {
			t.Fatal(err)
		}
		if d, err := cloned.digest(); err != nil || d != p.Digest {
			t.Fatal("lost window", err)
		}
		cloned.DateWindow.Before = "2027-01-01"
		if _, err := cloned.digest(); err == nil {
			t.Fatal("unbounded plan")
		}
		writer, err := e.Acquire(ctx, c, p.Spec.Target, "local")
		if err != nil {
			t.Fatal(err)
		}
		quota := int64(1000)
		req := TiDBRequest{
			Plan: p, Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
			Writer: writer, NextNumber: 1, Window: Window{Unlimited: true},
			Remaining:                        Limits{Rows: &quota, BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: 10 * time.Second},
			UseFreshGroupReadTimeout:         true,
			UseContinuedDateIndexReadTimeout: true,
			UseDateReadAhead:                 true,
			CombineDateChecks:                true,
		}
		f := newTiDBFixture(t)
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		beforeBatch := f.hooks.BeforeBatch
		if driftOnce {
			// Move row id=4 out of the approved hot window after candidate read
			// and before FOR UPDATE locks it. The row remains expired (< cutoff)
			// but outside DateWindow, so the hot run must skip it and leave it
			// for the cold sweep.
			f.hooks.BeforeBatch = func(op context.Context, b Batch) error {
				if driftOnce && b.Number == 1 {
					driftOnce = false
					if _, err := db.ExecContext(op, "UPDATE events SET dt='2025-12-05' WHERE id=4"); err != nil {
						return err
					}
				}
				return beforeBatch(op, b)
			}
		}
		ack := f.hooks.AfterCommit
		if interrupt {
			f.hooks.AfterCommit = func(op context.Context, rc Receipt) error {
				if err := ack(op, rc); err != nil {
					return err
				}
				if rc.Number == 2 {
					cancel()
				}
				return nil
			}
		}
		runner, err := e.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal("new", err)
		}
		result, err := runner.Run(runCtx)
		if interrupt {
			interrupt = false
			if err == nil || result.ConfirmedRows != 3 || result.DurableCursor == nil || result.DurableCursor.Number != 2 || result.Effect == Unknown {
				t.Fatal("stop", err, result)
			}
			var drifted string
			if err := db.QueryRowContext(ctx, "SELECT dt FROM events WHERE id=4").Scan(&drifted); err != nil || drifted != "2025-12-05" {
				t.Fatal("row moved outside DateWindow was deleted or missing", drifted, err)
			}
			req.Confirmed, req.NextNumber, req.Resume = result.ConfirmedRows, 3, result.DurableCursor
			req.UseFreshGroupReadTimeout, req.UseContinuedDateIndexReadTimeout, req.UseDateReadAhead, req.CombineDateChecks = false, false, false, false
			quota -= result.ConfirmedRows
			req.Binding.Epoch++
			var data []byte
			data, err = json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			var resume TiDBRequest
			if err = json.Unmarshal(data, &resume); err != nil {
				t.Fatal(err)
			}
			if err = e.Release(ctx, c, writer); err != nil {
				t.Fatal(err)
			}
			db.SetMaxIdleConns(0)
			if err = c.Close(); err != nil {
				t.Fatal(err)
			}
			c, err = db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { c.Close() })
			resume.Writer, err = e.Acquire(ctx, c, p.Spec.Target, "next-local")
			if err != nil || resume.Writer.ConnectionID == writer.ConnectionID {
				t.Fatal("acquire", err)
			}
			f.hooks.AfterCommit = ack
			f.hooks.BeforeBatch = beforeBatch
			runner, err = e.NewRun(ctx, c, resume, f.hooks)
			if err != nil {
				t.Fatal("resume", err)
			}
			result, err = runner.Run(ctx)
		}
		if err != nil || result.Reason != oak.ControlledExhausted || result.ConfirmedRows != result.CommittedRows {
			t.Fatal(result.Reason, result.Phase, err)
		}
		return result.ConfirmedRows
	}
	if n := run(); n != 23 {
		t.Fatal("hot", n)
	}
	if n := run(); n != 0 {
		t.Fatal("cold", n)
	}
	exec("INSERT INTO events VALUES (99,'2025-12-31',1)")
	var deleted int64
	for i := 0; i < 120 && deleted != 3; i++ {
		deleted += run()
	}
	var got string
	if err := c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&got); err != nil || got != "2,3" || deleted != 3 {
		t.Fatal(got, deleted, err)
	}
	exec("ALTER TABLE events DROP INDEX by_time")
	if _, err := e.PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, preview); !errors.Is(err, ErrPlan) {
		t.Fatal("lost index allowed primary fallback", err)
	}
}

func TestHistoryMultiGroupSkipsUnboundedProbes(t *testing.T) {
	for _, hitGroup := range []string{"", "tail"} {
		t.Run("hit="+hitGroup, func(t *testing.T) {
			p, first, _ := progressFixture(t)
			first.fields[0] = sql.NullString{String: "early", Valid: true}
			p.firstGroup = first.fields[0]
			p.highGroup = sql.NullString{String: "tail", Valid: true}
			p.Count = Count{State: "unavailable"}
			p.firstRead = 8 * time.Second
			p.Spec.TiDBScan.RequestsPerSec = 1000
			p.Spec.TiDBScan.FirstPageReadTimeout = 5 * time.Second
			hint := &TiDBFirstGroup{
				target: p.Spec.Target, shape: p.Shape, index: p.Index, column: p.Prefix[0],
				split: first.fields[0], progress: true, later: sql.NullString{String: "tail", Valid: true},
			}
			v := TiDBPreview{
				History:                  &TiDBHistory{Narrow: true},
				FirstGroup:               hint,
				ProbeHighGroup:           true,
				ProbeGroupDate:           true,
				ProbeFirstDate:           true,
				ProbeProgress:            true,
				ProbeLaterGroup:          true,
				ReverseProgressTail:      true,
				UseProgressTailBudget:    true,
				UseRemainingGroupBudget:  true,
				UnorderedFirstRangeCount: true,
				UnorderedGroupSetCount:   true,
				FirstGroupReadTimeout:    8 * time.Second,
				GroupDiscoveryTimeout:    10 * time.Second,
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			l := newTiDBLimiter(p.Spec.TiDBScan, 3*time.Second, nil)
			reverseSeeks, windowReads := 0, 0
			conn := newScriptConn(t, &mysqlScript{query: func(s string, args []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(s, " IN (") {
					return nil, fmt.Errorf("unexpected unordered group-set query during rotation: %s", s)
				}
				if strings.Contains(s, "AS recent") {
					return nil, fmt.Errorf("unexpected unbounded later-group probe during rotation: %s", s)
				}
				isExplain := strings.HasPrefix(s, "EXPLAIN ")
				if strings.Contains(s, "IS NULL") {
					if isExplain {
						return mysqlRows("id,access object,operator info",
							[]driver.Value{"Limit_1", "", "count:1"},
							[]driver.Value{"IndexRangeScan_2", "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)", `range:[NULL,NULL], keep order:true`}), nil
					}
					return mysqlRows("g,ts"), nil
				}
				if strings.Contains(s, "DESC LIMIT 1") {
					if isExplain {
						bound := `("early",+inf]`
						if len(args) == 2 {
							bound = `("early","` + args[1].Value.(string) + `")`
						}
						return mysqlRows("id,access object,operator info",
							[]driver.Value{"Limit_1", "", "count:1"},
							[]driver.Value{"IndexRangeScan_2", "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)", "range:" + bound + ", keep order:true, desc"}), nil
					}
					reverseSeeks++
					switch reverseSeeks {
					case 1:
						return mysqlRows("g", []driver.Value{"tail"}), nil
					case 2:
						return mysqlRows("g", []driver.Value{"middle"}), nil
					default:
						return mysqlRows("g"), nil
					}
				}
				if strings.Contains(s, "`g` >= ? AND `g` < ?") {
					if isExplain {
						return mysqlRows("id,access object,operator info",
							[]driver.Value{"Limit_1", "", "count:1"},
							[]driver.Value{"IndexRangeScan_2", "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)", `range:["","early"), keep order:true`}), nil
					}
					return mysqlRows("g,ts"), nil
				}
				if strings.Contains(s, "`ts` >= ? AND `ts` < ?") {
					g := args[0].Value.(string)
					start := args[1].Value.(string)
					before := args[2].Value.(string)
					if isExplain {
						return mysqlRows("id,access object,operator info",
							[]driver.Value{"Limit_1", "", "count:1"},
							[]driver.Value{"IndexRangeScan_2", "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)", `range:["` + g + `" "` + start + `","` + g + `" "` + before + `"), keep order:true`}), nil
					}
					windowReads++
					if g == hitGroup && before == "2026-01-02" {
						return mysqlRows("ts,id", []driver.Value{"2026-01-01", "8"}), nil
					}
					return mysqlRows("ts,id"), nil
				}
				return nil, fmt.Errorf("unexpected query: %s args=%v", s, args)
			}})
			if err := p.countGroups(ctx, conn, l, 1, v); err != nil {
				t.Fatal(err)
			}
			if reverseSeeks != 3 || p.DateWindow == nil {
				t.Fatalf("reverseSeeks=%d window=%+v", reverseSeeks, p.DateWindow)
			}
			if hitGroup == "" {
				if p.Count.State != "window_empty" || p.DateWindow.Start != "2025-12-31" || p.DateWindow.Before != "2026-01-01" || windowReads != 6 {
					t.Fatalf("empty rotation mismatch: count=%+v window=%+v reads=%d", p.Count, p.DateWindow, windowReads)
				}
				if len(p.groupBounds) != 0 {
					t.Fatalf("empty rotation must not cache group bounds: %v", p.groupBounds)
				}
			} else {
				if p.Count.State != "at_least" || p.Count.Rows != 1 || p.DateWindow.Start != "2026-01-01" || p.DateWindow.Before != "2026-01-02" || windowReads != 3 {
					t.Fatalf("hit rotation mismatch: count=%+v window=%+v reads=%d", p.Count, p.DateWindow, windowReads)
				}
				gotBounds := make([]string, len(p.groupBounds))
				for i, b := range p.groupBounds {
					gotBounds[i] = b.String
				}
				if strings.Join(gotBounds, ",") != "early,middle,tail" {
					t.Fatalf("unexpected group bounds: %v", p.groupBounds)
				}
			}
		})
	}
}

func TestHistoryMultiGroupLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	e := TiDBEngine{CompactChecks: true}
	exec := func(s string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(16),dt VARCHAR(32),x INT, KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	exec("INSERT INTO events VALUES " +
		"(1,NULL,'2026-01-01',1)," +
		"(2,'a','2026-01-01',2)," +
		"(3,'c','2026-01-01',3)," +
		"(4,'b','2025-12-31',4)," +
		"(5,'c','2025-12-02',5)," +
		"(6,'a','2026-01-02',6)," +
		"(7,'c',NULL,7)")
	spec := groupSpec()
	cfg := spec.TiDBScan
	cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
	cfg.FirstPageReadTimeout, cfg.GroupReadTimeout = 5*time.Second, 5*time.Second
	cfg.RequestsPerSec = 1000
	history := TiDBHistory{Narrow: true}
	preview := TiDBPreview{
		History:                  &history,
		HighReadTimeout:          3 * time.Second,
		ProbeHighGroup:           true,
		ProbeGroupDate:           true,
		ProbeFirstDate:           true,
		ExtendFirstGroupSeek:     true,
		ProbeProgress:            true,
		ExtendProgressSeek:       true,
		ProbeLaterGroup:          true,
		ReverseProgressTail:      true,
		UseProgressTailBudget:    true,
		UseRemainingGroupBudget:  true,
		UnorderedFirstRangeCount: true,
		UnorderedGroupSetCount:   true,
		FirstGroupReadTimeout:    8 * time.Second,
		GroupDiscoveryTimeout:    10 * time.Second,
		VerifyISO:                func(context.Context, TiDBISOCheck) (bool, error) { return true, nil },
	}
	run := func(beforeBatch func(context.Context, Batch) error) (int64, string) {
		t.Helper()
		p, err := e.PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, preview)
		if err != nil || p.Index != "by_time" || p.DateWindow == nil || p.Fallback != "" {
			t.Fatalf("plan err=%v index=%q fallback=%q window=%+v count=%+v", err, p.Index, p.Fallback, p.DateWindow, p.Count)
		}
		history = p.DateWindow.Next
		if p.Count.State == "window_empty" {
			return 0, p.DateWindow.Start + ".." + p.DateWindow.Before
		}
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		var cloned TiDBPlan
		if err := json.Unmarshal(raw, &cloned); err != nil {
			t.Fatal(err)
		}
		if d, err := cloned.digest(); err != nil || d != p.Digest {
			t.Fatalf("digest mismatch err=%v", err)
		}
		cloned.DateWindow.Before = "2027-01-01"
		if _, err := cloned.digest(); err == nil {
			t.Fatal("tampered DateWindow passed digest")
		}
		writer, err := e.Acquire(ctx, c, p.Spec.Target, "local")
		if err != nil {
			t.Fatal(err)
		}
		defer e.Release(ctx, c, writer)
		quota := int64(100)
		req := TiDBRequest{
			Plan: p, Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
			Writer: writer, NextNumber: 1, Window: Window{Unlimited: true},
			Remaining:                Limits{Rows: &quota, BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: 10 * time.Second},
			UseFreshGroupReadTimeout: true, UseContinuedGroupReadTimeout: true, UseReverseGroupSeek: true,
		}
		f := newTiDBFixture(t)
		if beforeBatch != nil {
			orig := f.hooks.BeforeBatch
			f.hooks.BeforeBatch = func(op context.Context, b Batch) error {
				if err := beforeBatch(op, b); err != nil {
					return err
				}
				return orig(op, b)
			}
		}
		runner, err := e.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		result, err := runner.Run(ctx)
		if err != nil || result.Reason != oak.ControlledExhausted || result.ConfirmedRows != result.CommittedRows {
			t.Fatalf("run err=%v reason=%v confirmed=%d committed=%d", err, result.Reason, result.ConfirmedRows, result.CommittedRows)
		}
		return result.ConfirmedRows, p.DateWindow.Start + ".." + p.DateWindow.Before
	}
	moved := false
	n, win := run(func(_ context.Context, b Batch) error {
		if !moved && b.Number == 2 {
			moved = true
			exec("UPDATE events SET dt='2025-12-31' WHERE id=3")
		}
		return nil
	})
	if win != "2026-01-01..2026-01-02" || n != 2 {
		t.Fatalf("hot run win=%s n=%d", win, n)
	}
	n, win = run(nil)
	if win != "2025-12-31..2026-01-01" || n != 2 {
		t.Fatalf("cold 2025-12-31 run win=%s n=%d", win, n)
	}
	n, win = run(nil)
	if win != "2025-12-31..2026-01-01" || n != 0 {
		t.Fatalf("empty narrow cold run win=%s n=%d", win, n)
	}
	var swept int64
	for i := 0; i < 40 && swept == 0; i++ {
		d, _ := run(nil)
		swept += d
	}
	var got string
	if err := c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&got); err != nil || got != "6,7" || swept != 1 {
		t.Fatalf("final rows=%q swept=%d err=%v", got, swept, err)
	}
}
