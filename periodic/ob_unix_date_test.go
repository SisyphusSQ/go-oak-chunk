package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

type obClockScript struct {
	t           *testing.T
	strategy    Strategy
	zone        string
	timeCol     string
	timeSQLType string
	timeInPK    bool
	pkOnlyTime  bool
	pages       map[string][][][]driver.Value
	pageIdx     map[string]int
	mu          sync.Mutex
	selectSQLs  []string
	selectArgs  [][]any
	deleteSQLs  []string
	deleteArgs  [][]any
	countSQLs   []string
	countArgs   [][]any
}

func (f *obClockScript) conn(id int64) *sql.Conn {
	f.t.Helper()
	if f.timeCol == "" {
		f.timeCol = "ts"
	}
	if f.pageIdx == nil {
		f.pageIdx = map[string]int{}
	}
	partitioned := f.strategy == OBPartition
	s := &mysqlScript{}
	s.begin = func() error { return nil }
	s.commit = func() error { return nil }
	s.rollback = func() error { return nil }
	s.exec = func(q string, args []driver.NamedValue) (driver.Result, error) {
		vals := make([]any, len(args))
		for i, a := range args {
			vals[i] = a.Value
		}
		f.mu.Lock()
		f.deleteSQLs = append(f.deleteSQLs, q)
		f.deleteArgs = append(f.deleteArgs, vals)
		f.mu.Unlock()
		return driver.RowsAffected(1), nil
	}
	s.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
		row := func(v ...driver.Value) (driver.Rows, error) {
			return mysqlRows(strings.Repeat("x,", len(v)-1)+"x", v), nil
		}
		vals := make([]any, len(args))
		for i, a := range args {
			vals[i] = a.Value
		}
		switch {
		case strings.HasPrefix(q, "SHOW VARIABLES"):
			return row("ob_compatibility_mode", "MYSQL")
		case q == obRouteSQL:
			return row(id, 1, int64(0))
		case q == obIdentitySQL:
			return row("5.7.25-OceanBase_CE-v4.3.5.6", int64(1002), "test@%", "app", id, int64(1), "")
		case q == obTenantSQL:
			return row(1)
		case q == obLimitsSQL:
			return row(f.zone, int64(3000000), int64(3000000), int64(3000000), int64(1000000), int64(1))
		case q == obTableIDSQL:
			return row(int64(42))
		case q == "SELECT CURRENT_USER()":
			return row("test@%")
		case q == obPlanSafetyQuery:
			return row(1, 1, 0, 0)
		case q == obColumnsSQL:
			timeKey := ""
			if f.timeInPK || f.pkOnlyTime {
				timeKey = "PRI"
			}
			var data [][]driver.Value
			if !f.pkOnlyTime {
				data = append(data, []driver.Value{"id", "bigint unsigned", "PRI", "NO", "", "", 0, 0})
			}
			data = append(data,
				[]driver.Value{f.timeCol, f.timeSQLType, timeKey, "NO", "DEFAULT_GENERATED", "", 0, 0},
				[]driver.Value{"tenant", "int", "", "NO", "", "", 0, 0},
			)
			return mysqlRows("name,type,key,null,extra,collation,bytes,precision", data...), nil
		case q == obPrimarySQL:
			if f.pkOnlyTime {
				return mysqlRows("seq,col,prefix,direction", []driver.Value{1, f.timeCol, nil, "A"}), nil
			}
			data := [][]driver.Value{{1, "id", nil, "A"}}
			if f.timeInPK {
				data = append(data, []driver.Value{2, f.timeCol, nil, "A"})
			}
			return mysqlRows("seq,col,prefix,direction", data...), nil
		case q == obLocalIndexSQL:
			return row("ix_ts")
		case q == obIndexIDSQL:
			return row("ix_ts", int64(71), int64(1))
		case q == obIndexColsSQL:
			return row("ix_ts", 1, f.timeCol, true)
		case q == obPartitionsSQL:
			return mysqlRows("part,method,expr,sub", []driver.Value{"p0", "RANGE", f.timeCol, nil}), nil
		case q == obTabletLocsSQL:
			return mysqlRows("part,id,count", []driver.Value{"p0", int64(90), int64(1)}), nil
		case strings.HasPrefix(q, "EXPLAIN "):
			op := "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n"
			if strings.Contains(q, "COUNT(*)") {
				op += "|0|SCALAR GROUP BY||1|1|\n|1|SUBPLAN SCAN|candidates|1|1|\n|2|LIMIT||1|1|\n"
				if partitioned {
					op += "|3|TABLE RANGE SCAN|events(ix_ts)|1|1|\nOutputs & filters:\n  partitions(p0)\n"
				} else {
					op += "|3|TABLE RANGE SCAN|events|1|1|\nOutputs & filters:\n  range_key([events.id]), is_index_back=false\n"
				}
			} else if partitioned {
				op += "|0|LIMIT||1|1|\n|1|TABLE RANGE SCAN|events(ix_ts)|1|1|\nOutputs & filters:\n  partitions(p0)\n"
			} else {
				op += "|0|LIMIT||1|1|\n|1|TABLE RANGE SCAN|events|1|1|\nOutputs & filters:\n  range_key([events.id]), is_index_back=false\n"
			}
			return mysqlRows("Query Plan", []driver.Value{op}), nil
		case q == "SHOW COUNT(*) WARNINGS":
			return row(0)
		case strings.Contains(q, "LIMIT 0 FOR UPDATE"):
			return mysqlRows("id"), nil
		case strings.Contains(q, "COUNT(*)"):
			f.mu.Lock()
			f.countSQLs = append(f.countSQLs, q)
			f.countArgs = append(f.countArgs, vals)
			f.mu.Unlock()
			return row(int64(2))
		case strings.Contains(q, "FORCE INDEX"):
			part := ""
			if strings.Contains(q, "PARTITION (`p0`)") {
				part = "p0"
			}
			f.mu.Lock()
			f.selectSQLs = append(f.selectSQLs, q)
			f.selectArgs = append(f.selectArgs, vals)
			idx := f.pageIdx[part]
			f.pageIdx[part] = idx + 1
			var page [][]driver.Value
			if idx < len(f.pages[part]) {
				page = f.pages[part][idx]
			}
			f.mu.Unlock()
			return mysqlRows("ts,id", page...), nil
		default:
			f.t.Errorf("unexpected query: %s", q)
			return nil, errors.New("unexpected")
		}
	}
	return newScriptConn(f.t, s)
}

func TestOBUnixPrimaryAndPartitionEndToEnd(t *testing.T) {
	cutoff := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		strategy  Strategy
		rule      string
		timeInPK  bool
		row1Stamp driver.Value
		row2Stamp driver.Value
		wantCut   int64
	}{
		{
			name:      "primary_seconds",
			strategy:  OBPrimary,
			rule:      UnixSeconds,
			row1Stamp: int64(999999999),
			row2Stamp: int64(1000000000),
			wantCut:   cutoff.Unix(),
		},
		{
			name:      "primary_milliseconds",
			strategy:  OBPrimary,
			rule:      UnixMilliseconds,
			row1Stamp: []byte("1700000000123"),
			row2Stamp: int64(1700000000456),
			wantCut:   cutoff.UnixMilli(),
		},
		{
			name:      "partition_seconds_numeric_order_and_time_in_pk",
			strategy:  OBPartition,
			rule:      UnixSeconds,
			timeInPK:  true,
			row1Stamp: int64(999999999),
			row2Stamp: int64(1000000000),
			wantCut:   cutoff.Unix(),
		},
		{
			name:      "partition_milliseconds",
			strategy:  OBPartition,
			rule:      UnixMilliseconds,
			row1Stamp: int64(1700000000000),
			row2Stamp: int64(1700000000500),
			wantCut:   cutoff.UnixMilli(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			part := ""
			if tc.strategy == OBPartition {
				part = "p0"
			}
			f := &obClockScript{
				t:           t,
				strategy:    tc.strategy,
				zone:        "+08:00",
				timeCol:     "ts",
				timeSQLType: "bigint",
				timeInPK:    tc.timeInPK,
				pages: map[string][][][]driver.Value{
					part: {
						{{tc.row1Stamp, []byte("10")}},
						{{tc.row2Stamp, []byte("11")}},
						nil,
					},
				},
			}
			spec := Spec{
				Target:     Target{Resource: "cluster", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events", TimeRule: tc.rule},
				TimeColumn: "ts",
				Strategy:   tc.strategy,
				CutoffUTC:  cutoff,
				Filters:    []Filter{{Field: "tenant", Op: "=", ValueType: "integer", Values: []string{"5"}}},
			}
			var engine OBEngine
			planConn := f.conn(99)
			plan, err := engine.Plan(context.Background(), planConn, spec, CountRequest{Cap: 100, Timeout: time.Second})
			if err != nil {
				t.Fatalf("Plan failed: %v", err)
			}
			if plan.Version != string(tc.strategy) {
				t.Fatalf("plan.Version = %q, want %q", plan.Version, tc.strategy)
			}
			if len(f.countSQLs) != 1 || !strings.Contains(f.countSQLs[0], "`ts` > 0 AND `ts` < ? AND `tenant` = ?") || f.countArgs[0][0] != tc.wantCut {
				t.Fatalf("unexpected count SQL/args: %v %v", f.countSQLs, f.countArgs)
			}

			writerConn := f.conn(1)
			writer, err := engine.Acquire(context.Background(), writerConn, plan.Spec.Target, "worker:1")
			if err != nil {
				t.Fatalf("Acquire failed: %v", err)
			}
			var receipts []Receipt
			hooks := OBHooks{
				BeforeBatch: func(context.Context, Batch) error { return nil },
				BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
					return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
				},
				AfterCommit: func(_ context.Context, r Receipt) error {
					receipts = append(receipts, r)
					return nil
				},
			}
			req := OBRequest{
				Binding:    Binding{TaskID: "1", RunID: "run-1", UnitID: "u1", ApprovedDigest: plan.Digest, Epoch: 1},
				Plan:       plan,
				Writers:    []Session{writer},
				Window:     Window{Unlimited: true},
				Remaining:  Limits{BatchSize: 1, RowsPerSec: 100, Statement: time.Second, Receipt: time.Second},
				NextNumber: 1,
			}
			runner, err := engine.NewRun(context.Background(), []*sql.Conn{writerConn}, req, hooks)
			if err != nil {
				t.Fatalf("NewRun failed: %v", err)
			}
			res, err := runner.Run(context.Background())
			if err != nil || res.Reason != oak.ControlledExhausted || res.ConfirmedRows != 2 {
				t.Fatalf("Run got res=%+v err=%v", res, err)
			}
			if len(receipts) != 2 {
				t.Fatalf("receipts=%d want 2", len(receipts))
			}
			for i, rc := range receipts {
				c := rc.Batch.Next
				if !c.TimeUTC.IsZero() || c.TimeRule != tc.rule || c.UnixTime == "" {
					t.Fatalf("receipt %d bad unix cursor: %+v", i, c)
				}
				if tc.timeInPK && string(c.Key[1]) != c.UnixTime {
					t.Fatalf("receipt %d PK time key mismatch: %q vs %q", i, c.Key[1], c.UnixTime)
				}
			}
			if len(f.deleteSQLs) != 2 || !strings.Contains(f.deleteSQLs[0], "`ts` > 0 AND `ts` < ? AND `tenant` = ?") || f.deleteArgs[0][0] != tc.wantCut {
				t.Fatalf("unexpected delete SQL/args: %v %v", f.deleteSQLs, f.deleteArgs)
			}

			// Verify resume accepts the first receipt's cursor and rejects wrong unit / non-zero TimeUTC.
			resumeCursor := receipts[0].Batch.Next
			resumeCursor.Confirmed = 1
			resumeReq := req
			resumeReq.NextNumber = 2
			resumeReq.Confirmed = 1
			resumeReq.Resume = map[string]Cursor{part: resumeCursor}
			if _, err := obResume(resumeReq); err != nil {
				t.Fatalf("obResume valid unix cursor failed: %v", err)
			}
			badUnit := resumeCursor
			if tc.rule == UnixSeconds {
				badUnit.TimeRule = UnixMilliseconds
			} else {
				badUnit.TimeRule = UnixSeconds
			}
			resumeReq.Resume = map[string]Cursor{part: badUnit}
			if _, err := obResume(resumeReq); !errors.Is(err, ErrCursor) {
				t.Fatalf("obResume accepted wrong unit: %v", err)
			}
			badTime := resumeCursor
			badTime.TimeUTC = cutoff.Add(-time.Hour)
			resumeReq.Resume = map[string]Cursor{part: badTime}
			if _, err := obResume(resumeReq); !errors.Is(err, ErrCursor) {
				t.Fatalf("obResume accepted non-zero TimeUTC on Unix: %v", err)
			}
			badDecimal := resumeCursor
			badDecimal.UnixTime = "0" + resumeCursor.UnixTime
			resumeReq.Resume = map[string]Cursor{part: badDecimal}
			if _, err := obResume(resumeReq); !errors.Is(err, ErrCursor) {
				t.Fatalf("obResume accepted non-canonical decimal: %v", err)
			}
		})
	}
}

func TestOBUnixRejections(t *testing.T) {
	cutoff := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	var engine OBEngine

	t.Run("reject_utc_session_for_unix", func(t *testing.T) {
		f := &obClockScript{t: t, strategy: OBPrimary, zone: "+00:00", timeCol: "ts", timeSQLType: "bigint"}
		spec := Spec{
			Target:     Target{Resource: "cluster", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events", TimeRule: UnixSeconds},
			TimeColumn: "ts", Strategy: OBPrimary, CutoffUTC: cutoff,
		}
		if _, err := engine.Plan(context.Background(), f.conn(1), spec, CountRequest{Cap: 10, Timeout: time.Second}); !errors.Is(err, ErrIdentity) {
			t.Fatalf("expected ErrIdentity for +00:00 on Unix, got %v", err)
		}
	})

	t.Run("reject_non_bigint_for_unix", func(t *testing.T) {
		f := &obClockScript{t: t, strategy: OBPrimary, zone: "+08:00", timeCol: "ts", timeSQLType: "datetime"}
		spec := Spec{
			Target:     Target{Resource: "cluster", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events", TimeRule: UnixSeconds},
			TimeColumn: "ts", Strategy: OBPrimary, CutoffUTC: cutoff,
		}
		if _, err := engine.Plan(context.Background(), f.conn(1), spec, CountRequest{Cap: 10, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure for datetime on Unix, got %v", err)
		}
	})

	t.Run("reject_primary_pk_equals_time_column", func(t *testing.T) {
		f := &obClockScript{t: t, strategy: OBPrimary, zone: "+08:00", timeCol: "ts", timeSQLType: "bigint", pkOnlyTime: true}
		spec := Spec{
			Target:     Target{Resource: "cluster", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events", TimeRule: UnixSeconds},
			TimeColumn: "ts", Strategy: OBPrimary, CutoffUTC: cutoff,
		}
		if _, err := engine.Plan(context.Background(), f.conn(1), spec, CountRequest{Cap: 10, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure when OBPrimary single PK equals TimeColumn, got %v", err)
		}
	})

	t.Run("reject_nonpositive_or_at_cutoff_row", func(t *testing.T) {
		for _, bad := range []driver.Value{int64(0), int64(-5), cutoff.Unix()} {
			f := &obClockScript{
				t: t, strategy: OBPrimary, zone: "+08:00", timeCol: "ts", timeSQLType: "bigint",
				pages: map[string][][][]driver.Value{"": {{{bad, []byte("1")}}}},
			}
			spec := Spec{
				Target:     Target{Resource: "cluster", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events", TimeRule: UnixSeconds},
				TimeColumn: "ts", Strategy: OBPrimary, CutoffUTC: cutoff,
			}
			plan, err := engine.Plan(context.Background(), f.conn(99), spec, CountRequest{Cap: 10, Timeout: time.Second})
			if err != nil {
				t.Fatalf("Plan failed: %v", err)
			}
			if _, err := obReadPageWithExplain(context.Background(), f.conn(1), plan, "", nil, 1, false); !errors.Is(err, ErrCandidate) {
				t.Fatalf("expected ErrCandidate for bad unix value %v, got %v", bad, err)
			}
		}
	})
}

func TestOBDatePrimaryAndPartitionEndToEnd(t *testing.T) {
	// Cross-day instant: 2026-12-11T19:00:00Z == 2026-12-12 03:00:00 +08:00.
	// UTC boundary is 2026-12-11; BeijingCalendar boundary is 2026-12-12.
	crossDay := time.Date(2026, 12, 11, 19, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		strategy Strategy
		rule     string
		zone     string
		timeInPK bool
		wantCut  string
		rowDate  string
		badDate  string
	}{
		{
			name:     "primary_utc_date",
			strategy: OBPrimary,
			rule:     "",
			zone:     "+00:00",
			wantCut:  "2026-12-11",
			rowDate:  "2026-12-10",
			badDate:  "2026-12-11",
		},
		{
			name:     "primary_beijing_calendar_date",
			strategy: OBPrimary,
			rule:     BeijingCalendar,
			zone:     "+08:00",
			wantCut:  "2026-12-12",
			rowDate:  "2026-12-11",
			badDate:  "2026-12-12",
		},
		{
			name:     "partition_beijing_calendar_date_in_pk",
			strategy: OBPartition,
			rule:     BeijingCalendar,
			zone:     "+08:00",
			timeInPK: true,
			wantCut:  "2026-12-12",
			rowDate:  "2026-12-11",
			badDate:  "2026-12-12",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			part := ""
			if tc.strategy == OBPartition {
				part = "p0"
			}
			f := &obClockScript{
				t: t, strategy: tc.strategy, zone: tc.zone, timeCol: "biz_date", timeSQLType: "date", timeInPK: tc.timeInPK,
				pages: map[string][][][]driver.Value{
					part: {{{tc.rowDate, []byte("7")}}, nil},
				},
			}
			spec := Spec{
				Target:     Target{Resource: "cluster", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events", TimeRule: tc.rule},
				TimeColumn: "biz_date", Strategy: tc.strategy, CutoffUTC: crossDay,
			}
			var engine OBEngine
			plan, err := engine.Plan(context.Background(), f.conn(99), spec, CountRequest{Cap: 100, Timeout: time.Second})
			if err != nil {
				t.Fatalf("Plan failed: %v", err)
			}
			if len(f.countArgs) != 1 || f.countArgs[0][0] != tc.wantCut {
				t.Fatalf("count cutoff arg=%v want %q", f.countArgs, tc.wantCut)
			}
			writerConn := f.conn(1)
			writer, err := engine.Acquire(context.Background(), writerConn, plan.Spec.Target, "worker:1")
			if err != nil {
				t.Fatalf("Acquire failed: %v", err)
			}
			var receipts []Receipt
			hooks := OBHooks{
				BeforeBatch: func(context.Context, Batch) error { return nil },
				BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
					return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
				},
				AfterCommit: func(_ context.Context, r Receipt) error {
					receipts = append(receipts, r)
					return nil
				},
			}
			runner, err := engine.NewRun(context.Background(), []*sql.Conn{writerConn}, OBRequest{
				Binding:    Binding{TaskID: "1", RunID: "run-date", UnitID: "u1", ApprovedDigest: plan.Digest, Epoch: 1},
				Plan:       plan,
				Writers:    []Session{writer},
				Window:     Window{Unlimited: true},
				Remaining:  Limits{BatchSize: 10, RowsPerSec: 100, Statement: time.Second, Receipt: time.Second},
				NextNumber: 1,
			}, hooks)
			if err != nil {
				t.Fatalf("NewRun failed: %v", err)
			}
			res, err := runner.Run(context.Background())
			if err != nil || res.Reason != oak.ControlledExhausted || res.ConfirmedRows != 1 {
				t.Fatalf("Run got res=%+v err=%v", res, err)
			}
			if len(f.deleteArgs) != 1 || f.deleteArgs[0][0] != tc.wantCut {
				t.Fatalf("delete cutoff arg=%v want %q", f.deleteArgs, tc.wantCut)
			}
			c := receipts[0].Batch.Next
			if c.TimeUTC.Format(time.DateOnly) != tc.rowDate || c.TimeRule != "" || c.UnixTime != "" {
				t.Fatalf("bad date cursor: %+v", c)
			}
			if tc.timeInPK && string(c.Key[1]) != tc.rowDate {
				t.Fatalf("PK date key=%q want %q", c.Key[1], tc.rowDate)
			}
			// Reject a date equal to dateBoundary even though 00:00:00Z < crossDay when Beijing hour >= 08:00.
			badCursor := c
			badCursor.TimeUTC, _ = time.Parse(time.DateOnly, tc.badDate)
			if tc.timeInPK {
				badCursor.Key[1] = []byte(tc.badDate)
			}
			if _, err := obKeys(plan, badCursor); !errors.Is(err, ErrCursor) {
				t.Fatalf("expected ErrCursor for date at boundary %q, got %v", tc.badDate, err)
			}
		})
	}

	t.Run("reject_beijing_datetime_rules_and_duplicate_filter_on_date", func(t *testing.T) {
		var engine OBEngine
		for _, rule := range []string{Beijing, BeijingUTCDatetime} {
			f := &obClockScript{t: t, strategy: OBPrimary, zone: "+08:00", timeCol: "biz_date", timeSQLType: "date"}
			spec := Spec{
				Target:     Target{Resource: "cluster", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events", TimeRule: rule},
				TimeColumn: "biz_date", Strategy: OBPrimary, CutoffUTC: crossDay,
			}
			if _, err := engine.Plan(context.Background(), f.conn(1), spec, CountRequest{Cap: 10, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
				t.Fatalf("expected ErrStructure for DATE with rule %q, got %v", rule, err)
			}
		}
		f := &obClockScript{t: t, strategy: OBPrimary, zone: "+08:00", timeCol: "biz_date", timeSQLType: "date"}
		spec := Spec{
			Target:     Target{Resource: "cluster", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events", TimeRule: BeijingCalendar},
			TimeColumn: "biz_date", Strategy: OBPrimary, CutoffUTC: crossDay,
			Filters: []Filter{{Field: "biz_date", Op: "IS NOT NULL"}},
		}
		if _, err := engine.Plan(context.Background(), f.conn(1), spec, CountRequest{Cap: 10, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
			t.Fatalf("expected ErrStructure for duplicate DATE filter, got %v", err)
		}
	})
}
