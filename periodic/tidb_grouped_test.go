package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

type groupedFixture struct {
	*tidbFixture
	spec         Spec
	groupedPages int
}

func newGroupedFixture(t *testing.T) *groupedFixture {
	f := &groupedFixture{tidbFixture: newTiDBFixture(t), spec: groupSpec()}
	f.iso, f.single = true, true
	f.spec.TimeColumn, f.spec.Target = "ts", tidbTestTarget
	f.spec.TiDBScan.RequestsPerSec = 1000
	f.req.ISOScanRows = 5000
	f.conn = newScriptConn(t, &mysqlScript{
		query:    f.query,
		begin:    func() error { f.trx = true; return nil },
		commit:   func() error { f.trx = false; f.commits++; return nil },
		rollback: func() error { f.trx = false; f.rollbacks++; return nil },
		exec: func(q string, args []driver.NamedValue) (driver.Result, error) {
			if !f.trx || !strings.Contains(q, "WHERE `ts` < ? AND `group_key` IS NULL AND `id` IN (?)") || !strings.Contains(q, "UTC_TIMESTAMP(6) < ?") || args[0].Value != "2026-01-02" || args[1].Value != int64(7) {
				t.Fatal(q)
			}
			f.writes++
			return driver.RowsAffected(1), nil
		},
	})
	return f
}

func (f *groupedFixture) query(q string, a []driver.NamedValue) (driver.Rows, error) {
	switch {
	case strings.HasPrefix(q, "SELECT (COLLATION("):
		if strings.Count(q, "COLLATION(") != 1 || !strings.Contains(q, "COLLATE utf8mb4_bin") {
			f.t.Fatal("expected one distinct collation proof")
		}
		var result driver.Value = int64(1)
		switch f.fault {
		case "probe_error":
			return nil, errors.New("collation check denied")
		case "probe_null":
			result = nil
		case "no_pad":
			result = int64(0)
		case "probe_drift":
			if f.prepared > 0 {
				result = int64(0)
			}
		}
		return mysqlRows("verified", []driver.Value{result}), nil
	case q == tidbGroupSQL:
		if f.fault == "catalog" {
			return nil, errors.New("catalog denied")
		}
		var data [][]driver.Value
		for i, name := range []string{"group_key", "ts", "p1", "rpage"} {
			row := []driver.Value{"idx_g", int64(7), int64(i + 1), int64(1), "BTREE", "A", "YES", nil, name, "varchar(32)", "utf8mb4_bin", int64(128), "YES", ""}
			switch f.fault {
			case "prefix":
				row[7] = int64(5)
			case "invisible":
				row[6] = "NO"
			case "order":
				row[5] = "D"
			case "collation":
				row[10] = "utf8mb4_general_ci"
			case "nullable":
				row[12] = "?"
			case "sequence":
				row[2] = int64(1)
			case "replaced":
				row[1] = int64(8)
			case "drift":
				if f.prepared > 0 {
					row[1] = int64(8)
				}
			}
			data = append(data, row)
		}
		return mysqlRows("index,id,seq,nonunique,type,order,visible,prefix,name,kind,collation,width,nullable,extra", data...), nil
	case strings.HasSuffix(q, "FOR UPDATE"):
		if !strings.Contains(q, "FORCE INDEX (`PRIMARY`)") || !strings.Contains(q, "`group_key` IS NULL") || a[0].Value != int64(7) {
			f.t.Fatal(q)
		}
		if f.fault == "moved" {
			return mysqlRows("id,ts"), nil
		}
		date := "2025-02-01"
		switch f.fault {
		case "invalid_lock":
			date = "2025-02-29"
		case "recent":
			date = "2026-01-02"
		}
		return mysqlRows("id,ts", []driver.Value{"7", date}), nil
	case !strings.Contains(q, "FORCE INDEX (`idx_g`)"):
		return f.tidbFixture.query(q, a)
	}
	if strings.Contains(q, "OFFSET") || strings.Contains(q, "DISTINCT") || !strings.Contains(q, " LIMIT ") {
		f.t.Fatal(q)
	}
	probe := strings.HasSuffix(q, "ORDER BY `group_key` LIMIT 1")
	firstNonNull := strings.Contains(q, "`group_key` >= ?")
	continuation := strings.Contains(q, "`id` > ?")
	if strings.HasPrefix(q, "EXPLAIN ") {
		if f.fault == "query" {
			return nil, errors.New("denied")
		}
		var lower string
		switch {
		case firstNonNull:
			lower = `["",+inf]`
		case probe:
			lower = "[NULL,NULL]"
		case continuation:
			lower = `(NULL "2025-02-01" NULL "" 7,NULL +inf]`
		default:
			lower = `[NULL -inf,NULL "2026-01-02")`
		}
		scan := "IndexRangeScan_9"
		access := "table:events, index:idx_g(group_key, ts, p1, rpage)"
		limit := "Limit_2"
		order := "true"
		switch f.fault {
		case "topn":
			limit = "TopN_2"
		case "sort":
			limit = "Sort_2"
		case "no_limit":
			limit = "Projection_2"
		case "full":
			scan = "IndexFullScan_1"
		case "table":
			scan = "TableFullScan_1"
		case "wrong_index":
			access += "bad"
		case "unordered":
			order = "false"
		case "closed":
			if continuation {
				lower = "[" + lower[1:]
			}
		case "coarse":
			if continuation {
				lower = `[NULL "2025-02-01",NULL +inf]`
			}
		}
		return mysqlRows("id,access object,operator info", []driver.Value{limit, "", "offset:0, count:1"}, []driver.Value{scan, access, "range:" + lower + ", keep order:" + order}), nil
	}
	if firstNonNull {
		return mysqlRows("group"), nil
	}
	if probe {
		return mysqlRows("group", []driver.Value{nil}), nil
	}
	if !strings.Contains(q, "`ts` < ?") || !strings.Contains(q, "`id` <= ? ORDER BY `ts`, `p1`, `rpage`, `id` LIMIT ?") || a[len(a)-2].Value != int64(9) {
		f.t.Fatal(q)
	}
	f.groupedPages++
	if continuation {
		if strings.Count(q, "`group_key` IS NULL") != 4 || !strings.Contains(q, "`p1` IS NOT NULL") || !strings.Contains(q, "`p1` IS NULL AND `rpage` > ?") {
			f.t.Fatal(q)
		}
		return mysqlRows("ts,p1,rpage,id"), nil
	}
	if f.fault == "no_match" {
		return mysqlRows("ts,p1,rpage,id"), nil
	}
	date := "2025-02-01"
	if f.fault == "invalid_date" {
		date = "2025-02-29"
	}
	return mysqlRows("ts,p1,rpage,id", []driver.Value{date, nil, "", "7"}), nil
}

func (f *groupedFixture) preview() error {
	p, err := (TiDBEngine{}).Plan(context.Background(), f.conn, f.spec, CountRequest{Cap: 1, Timeout: time.Second})
	f.req.Plan = p
	if err != nil {
		return err
	}
	f.req.Writer = Session{Target: p.Spec.Target, ConnectionID: 13, Worker: "lease"}
	f.req.Binding = Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest}
	f.req.NextNumber = 1
	f.req.Remaining = Limits{BatchSize: 1, RowsPerSec: 500, Statement: time.Second, Receipt: time.Second}
	f.req.Window = Window{Start: time.Now().UTC().Add(-time.Minute), End: time.Now().UTC().Add(time.Minute)}
	return nil
}

func TestTiDBPrimaryPreviewReadBudget(t *testing.T) {
	for _, tc := range []struct {
		name, config, hint string
		parent, want       time.Duration
	}{
		{"legacy", "{}", "3000", 10 * time.Second, 3 * time.Second},
		{"opt_in", `{"PrimaryReadTimeout":5000000000}`, "5000", 10 * time.Second, 5 * time.Second},
		{"short_parent", `{"PrimaryReadTimeout":5000000000}`, "5000", time.Second, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGroupedFixture(t)
			f.fault = "no_pad"
			f.pages = [][][]driver.Value{{{"1", "2026-01-02"}}}
			if err := json.Unmarshal([]byte(tc.config), f.spec.TiDBScan); err != nil {
				t.Fatal(err)
			}
			reads := 0
			if err := f.conn.Raw(func(raw any) error {
				raw.(*mysqlScript).observeSQL = func(ctx context.Context, q string) {
					if !strings.HasPrefix(q, "SELECT /*+") || !(strings.Contains(q, "AS sample") || strings.Contains(q, "`id`, `ts` FROM")) {
						return
					}
					reads++
					end, ok := ctx.Deadline()
					left := time.Until(end)
					if !ok || left > tc.want || left < tc.want-500*time.Millisecond || !strings.Contains(q, "MAX_EXECUTION_TIME("+tc.hint+")") {
						t.Errorf("read %d has wrong limit %v, expected %v and %sms", reads, left, tc.want, tc.hint)
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			p, err := (TiDBEngine{}).PlanWithISOPrefix(context.Background(), f.conn, f.spec, CountRequest{Cap: 1, Timeout: tc.parent}, 256)
			if err != nil || reads != 2 || p.Index != "PRIMARY" || p.Count.State != "at_least" || f.writes != 0 {
				t.Fatalf("reads=%d index=%s state=%s writes=%d err=%v", reads, p.Index, p.Count.State, f.writes, err)
			}
		})
	}
}

func TestTiDBPrimaryReadBudgetFences(t *testing.T) {
	for _, d := range []time.Duration{-time.Second, time.Microsecond, 5*time.Second + time.Millisecond} {
		s := groupSpec()
		s.TiDBScan.PrimaryReadTimeout = d
		if tidbValidSpec(s) {
			t.Fatalf("accepted %v", d)
		}
	}
	f := newGroupedFixture(t)
	cfg := f.spec.TiDBScan
	raw, err := json.Marshal(cfg)
	if err != nil || strings.Contains(string(raw), "PrimaryReadTimeout") {
		t.Fatalf("changed legacy scan encoding: %v", err)
	}
	f.fault = "no_pad"
	f.pages = [][][]driver.Value{{{"1", "2026-01-02"}}}
	cfg.PrimaryReadTimeout = 5 * time.Second
	if err := f.preview(); err != nil {
		t.Fatal(err)
	}
	run := f.runner().(*tidbRun)
	if run.limiter.statement != time.Second || run.req.Remaining.Statement != time.Second {
		t.Fatal("read budget changed a shorter statement limit")
	}
	f.req.Plan.Spec.TiDBScan.PrimaryReadTimeout = time.Second
	if _, err := (TiDBEngine{}).NewRun(context.Background(), f.conn, f.req, f.hooks); !errors.Is(err, ErrPlan) {
		t.Fatalf("reused plan after read budget changed: %v", err)
	}
	f = newGroupedFixture(t)
	f.spec.TiDBScan.PrimaryReadTimeout = 500 * time.Millisecond
	if err := f.preview(); err != nil {
		t.Fatal(err)
	}
	if run := f.runner().(*tidbRun); run.limiter.statement != time.Second || len(run.plan.GroupColumns) == 0 {
		t.Fatal("primary read budget affected grouped execution")
	}
}

func TestTiDBGroupedAdmission(t *testing.T) {
	for _, fault := range []string{"no_pad", "probe_null", "probe_error", "closed", "coarse", "prefix", "invisible", "order", "sequence", "collation", "nullable", "sort", "topn", "no_limit", "table", "full", "unordered", "wrong_index", "catalog", "query", "invalid_date", "probe_timeout"} {
		t.Run(fault, func(t *testing.T) {
			f := newGroupedFixture(t)
			f.fault = fault
			f.pages = [][][]driver.Value{{{"1", "2026-01-02"}}}
			if fault == "probe_timeout" {
				f.spec.TiDBScan.ProbeTimeout = time.Nanosecond
			}
			err := f.preview()
			p := f.req.Plan
			switch fault {
			case "catalog", "query", "invalid_date", "probe_timeout", "probe_error":
				if err == nil || p.Digest != "" || p.Count.State != "unavailable" || f.reads != 0 {
					t.Fatal(err, p.Count)
				}
			default:
				if (fault == "no_pad" || fault == "probe_null") && (p.Fallback != "index_ineligible" || f.groupedPages != 0) {
					t.Fatal("unproven ordering admitted", p.Index, p.Fallback)
				}
				if (fault == "closed" || fault == "coarse") && p.Fallback != "index_plan" {
					t.Fatal("bad continuation bound accepted", p.Index, p.Fallback)
				}
				if err != nil || p.Index != "PRIMARY" || p.Fallback == "" || p.Count.Rows != 0 || p.Count.State != "at_least" || f.reads != 1 {
					t.Fatal(err, p.Index, p.Count)
				}
				f.spec.TiDBScan.AllowPrimary = false
				if err = f.preview(); !errors.Is(err, ErrPlan) || f.reads != 1 {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestTiDBGroupedFences(t *testing.T) {
	for _, fault := range []string{"", "moved", "recent", "invalid_lock", "invalid_date", "topn", "drift", "replaced", "no_pad", "probe_drift", "closed", "coarse", "registration", "before_commit", "lease", "receipt", "count", "highkey", "budget", "empty_receipt"} {
		t.Run(fault, func(t *testing.T) {
			f := newGroupedFixture(t)
			if err := f.preview(); err != nil {
				t.Fatal(err)
			}
			if f.req.Plan.Index != "idx_g" || f.req.Plan.Count.State != "at_least" {
				t.Fatal("bad admission")
			}
			f.fault = fault
			switch fault {
			case "count":
				f.req.Plan.Count = Count{At: time.Now(), State: "exact"}
			case "highkey":
				f.req.Plan.HighKey[0] = []byte("8")
			case "budget":
				f.req.Plan.Spec.TiDBScan.RequestsPerSec = 999
			case "empty_receipt":
				ack := f.hooks.AfterCommit
				f.hooks.AfterCommit = func(ctx context.Context, r Receipt) error {
					if r.AffectedRows == 0 {
						return errors.New("no checkpoint")
					}
					return ack(ctx, r)
				}
			}
			ctx := context.Background()
			r, err := (TiDBEngine{}).NewRun(ctx, f.conn, f.req, f.hooks)
			switch fault {
			case "count", "highkey", "budget", "replaced", "no_pad":
				if r != nil || err == nil {
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			out, err := r.Run(ctx)
			if f.high != 1 || f.reads != 0 {
				t.Fatal("strategy or high bound changed")
			}
			switch fault {
			case "", "moved", "recent":
				want := int64(1)
				if fault != "" {
					want = 0
				}
				if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != want || f.receipts != 2 || f.commits != 1 || f.writes != int(want) || string(out.DurableCursor.Key[0]) != "end/1" {
					t.Fatal(out, err)
				}
			case "closed", "coarse", "empty_receipt":
				if err == nil || out.ConfirmedRows != 1 || string(out.DurableCursor.Key[0]) != "row/1" || f.writes != 1 || f.receipts != 1 {
					t.Fatal(out, err)
				}
			case "receipt":
				if !errors.Is(err, ErrReceipt) || out.DurableCursor != nil || out.Effect != Committed || f.writes != 1 {
					t.Fatal(out, err)
				}
			default:
				if err == nil || out.DurableCursor != nil || f.commits != 0 || f.receipts != 0 || f.writes > 0 && fault != "before_commit" {
					t.Fatal(out, err)
				}
			}
		})
	}
}

func TestTiDBGroupedCursor(t *testing.T) {
	f := newGroupedFixture(t)
	if err := f.preview(); err != nil {
		t.Fatal(err)
	}
	p := f.req.Plan
	text := func(s string) sql.NullString { return sql.NullString{Valid: true, String: s} }
	for mask := 0; mask < 8; mask++ {
		pos := tidbPosition{ordinal: 1, id: []byte("7")}
		pos.fields[1] = text("2025-12-31T23:59:59.123456")
		for i, col := range []int{0, 2, 3} {
			if mask&(1<<i) != 0 {
				pos.fields[col] = text("")
			}
		}
		c := pos.cursor()
		for _, v := range c.Key {
			if len(v) == 0 {
				t.Fatal("empty segment")
			}
		}
		encoded, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		var copy Cursor
		if err = json.Unmarshal(encoded, &copy); err != nil {
			t.Fatal(err)
		}
		got, err := p.decodePosition(copy)
		if err != nil || got.fields != pos.fields || !slices.Equal(got.id, pos.id) {
			t.Fatal(err)
		}
		for i, parts := range [][][]byte{{nil, []byte("row/0"), []byte("row/01"), []byte("end/1"), []byte("row/17")}, {nil, {2}, {0, 0}}, {nil, {0}, {1}, append([]byte{1}, "2026-01-02"...)}, {{1, 255}}, {nil}, {{}, []byte("10"), []byte("01")}} {
			for _, value := range parts {
				bad := copyCursor(c)
				bad.Key[i] = value
				if _, err = p.decodePosition(bad); !errors.Is(err, ErrCursor) {
					t.Fatalf("field %d accepted", i)
				}
			}
		}
	}
}

func TestTiDBScanPacing(t *testing.T) {
	cfg := groupSpec().TiDBScan
	cfg.RowsPerSec = 100
	l := newTiDBLimiter(cfg, time.Second, nil)
	now := time.Now()
	l.account(now, time.Millisecond, 10, false, nil)
	if l.next.Sub(now) != 100*time.Millisecond {
		t.Fatal("row rate")
	}
	l.account(now, time.Millisecond, 0, false, nil)
	if l.next.Sub(now) != 20*time.Millisecond || l.stats.EmptyPages != 1 {
		t.Fatal("empty read not paced")
	}
	l.account(now, 300*time.Millisecond, 0, true, nil)
	if l.next.Sub(now) != 320*time.Millisecond {
		t.Fatal("latency backoff")
	}
	l.account(now, time.Second, 0, false, context.DeadlineExceeded)
	if l.next.Sub(now) != 1060*time.Millisecond || l.stats.Timeouts != 1 {
		t.Fatal("timeout backoff")
	}
	l.account(now, time.Millisecond, 1, false, nil)
	if l.next.Sub(now) != 60*time.Millisecond {
		t.Fatal("slow recovery")
	}
	l.next = time.Now().Add(time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := l.do(ctx, false, func(context.Context) (int, error) { t.Fatal("issued late read"); return 0, nil }); !errors.Is(err, context.DeadlineExceeded) || l.stats.Wait == 0 {
		t.Fatal(err)
	}
}

func TestTiDBScanNoLegacyDigestChange(t *testing.T) {
	s := groupSpec()
	s.TiDBScan = nil
	old := struct {
		RequireFullBatch bool
		Target           Target
		Strategy         Strategy
		TimeColumn       string
		CutoffUTC        time.Time
		Filters          []Filter
	}{false, s.Target, s.Strategy, s.TimeColumn, s.CutoffUTC, nil}
	a, _ := planHash(s)
	b, _ := planHash(old)
	if a != b {
		t.Fatal("legacy digest changed")
	}
}

func TestTiDBScanWaitExitReason(t *testing.T) {
	for _, kind := range []string{"cancel", "duration", "window", "rows", "empty_drift"} {
		t.Run(kind, func(t *testing.T) {
			f := newGroupedFixture(t)
			if kind == "empty_drift" {
				f.fault = "no_match"
			}
			if err := f.preview(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch kind {
			case "cancel":
				f.hooks.OnScan = func(TiDBScanStats) { cancel() }
			case "window":
				f.req.Window.End = time.Now().UTC().Add(20 * time.Millisecond)
			case "duration":
				d := 10 * time.Millisecond
				f.req.Remaining.Duration = &d
			case "rows":
				f.req.Remaining.Rows = new(int64)
			}
			r := f.runner()
			if kind == "empty_drift" {
				f.fault = "replaced"
			}
			if kind == "window" || kind == "duration" {
				r.(*tidbRun).limiter.next = time.Now().Add(time.Hour)
			}
			out, err := r.Run(ctx)
			if out.Batches != 0 || f.writes != 0 || f.commits != 0 || f.receipts != 0 {
				t.Fatal(out)
			}
			switch kind {
			case "cancel":
				if !errors.Is(err, context.Canceled) || out.Reason != oak.ControlledCanceled {
					t.Fatal(out, err)
				}
			case "duration":
				if !errors.Is(err, context.DeadlineExceeded) || out.Reason != oak.ControlledTimeout {
					t.Fatal(out, err)
				}
			case "window":
				if !errors.Is(err, ErrWindow) || out.Reason != oak.ControlledGuardDenied {
					t.Fatal(out, err)
				}
			case "rows":
				if err != nil || out.Reason != oak.ControlledBudgetReached {
					t.Fatal(out, err)
				}
			case "empty_drift":
				if !errors.Is(err, ErrStructure) || out.Reason == oak.ControlledExhausted {
					t.Fatal(out, err)
				}
			}
		})
	}
}

func TestTiDBScanValidation(t *testing.T) {
	for _, bad := range []func(*TiDBScan){
		func(c *TiDBScan) { c.RowsPerSec = 0 },
		func(c *TiDBScan) { c.RequestsPerSec = 0 },
		func(c *TiDBScan) { c.PageRows = 5001 },
		func(c *TiDBScan) { c.MaxGroups = 0 },
		func(c *TiDBScan) { c.ProbeTimeout = 0 },
		func(c *TiDBScan) { c.GroupIndex = "invalid name" },
	} {
		f := newGroupedFixture(t)
		bad(f.spec.TiDBScan)
		if err := f.preview(); !errors.Is(err, ErrPlan) || f.high != 0 {
			t.Fatal(err)
		}
	}
}

// Model wall time using the limiter's actual spacing, without sleeping.
// Latency is per complete SQL request, including any prepare round trips.
// Identity and catalog queries are extra and share the count deadline.
func TestTiDBScanLatencyBudget(t *testing.T) {
	cfg := groupSpec().TiDBScan
	for _, tc := range []struct {
		latency, probe, total time.Duration
	}{
		{time.Millisecond, 720 * time.Millisecond, 1381 * time.Millisecond},
		{60 * time.Millisecond, 2160 * time.Millisecond, 4200 * time.Millisecond},
		{100 * time.Millisecond, 3600 * time.Millisecond, 7 * time.Second},
		{140 * time.Millisecond, 5040 * time.Millisecond, 9800 * time.Millisecond},
	} {
		l := newTiDBLimiter(cfg, 3*time.Second, nil)
		start := time.Unix(1, 0)
		now := start
		request := func(rows int, explain bool) {
			if now.Before(l.next) {
				now = l.next
			}
			l.account(now, tc.latency, rows, explain, nil)
			now = now.Add(tc.latency)
		}
		request(8, false)
		request(1, false)
		probeStart := now
		// Nullable group with no actual NULLs: one miss at each end.
		for i := 0; i < cfg.MaxGroups+2; i++ {
			request(0, true)
			if i == 0 || i == cfg.MaxGroups+1 {
				request(0, false)
			} else {
				request(1, false)
			}
		}
		probe := now.Sub(probeStart)
		for i := 0; i < cfg.MaxGroups; i++ {
			request(0, true)
			request(0, false)
		}
		total := now.Sub(start)
		t.Logf("latency=%v probe=%v total=%v requests=%d", tc.latency, probe, total, l.stats.Requests)
		if probe != tc.probe || total != tc.total || l.stats.Requests != 70 || l.stats.Rows != 25 {
			t.Fatal("unexpected scan cost")
		}
	}
}
