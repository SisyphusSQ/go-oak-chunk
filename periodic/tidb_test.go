package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

// No driver registration or socket. Exercise real database/sql transaction,
// cancellation and serialization boundaries using a scripted connector.
type tidbFixture struct {
	highID                                                                string
	scanLimits                                                            []int64
	t                                                                     *testing.T
	conn                                                                  *sql.Conn
	req                                                                   TiDBRequest
	hooks                                                                 TiDBHooks
	events                                                                []string
	iso, hidden, single                                                   bool
	version, timeType, fault, zone                                        string
	connection                                                            int64
	trx                                                                   bool
	high, reads, prepared, writes, receipts, commits, rollbacks, warnings int
	pages, locked                                                         [][][]driver.Value
	effects                                                               int64
}

var tidbTestTarget = Target{Resource: "fixture", ServerUUID: TiDBClusterIdentity, Schema: "app", Table: "events"}

func newTiDBFixture(t *testing.T) *tidbFixture {
	f := &tidbFixture{t: t, connection: 13, version: "8.0.11-TiDB-v8.1.0", timeType: "datetime(6)", effects: 1}
	f.pages = [][][]driver.Value{{{"a", "8"}}, {{"B", "9"}}}
	f.locked = f.pages
	f.conn = newScriptConn(t, &mysqlScript{query: f.query, exec: f.exec,
		begin: func() error { f.events = append(f.events, "begin"); f.trx = true; return nil },
		commit: func() error {
			f.events = append(f.events, "commit")
			f.trx = false
			f.commits++
			if f.fault == "commit" {
				return errors.New("lost")
			}
			return nil
		},
		rollback: func() error {
			f.trx = false
			f.rollbacks++
			if f.fault == "rollback" {
				return errors.New("lost")
			}
			return nil
		},
	})
	f.hooks = TiDBHooks{
		BeforeBatch: func(_ context.Context, b Batch) error {
			f.events = append(f.events, "prepare")
			f.prepared++
			b.Next.Key[0][0] = 'x'
			return nil
		},
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			f.events = append(f.events, "fence")
			return StatementPermit{Batch: b.ControlledBatch, Registered: f.fault != "registration", Authorized: f.fault != "lease"}, nil
		},
		BeforeCommit: func(_ context.Context, b Batch) error {
			f.events = append(f.events, "recheck")
			if f.fault == "before_commit" {
				return ErrBeforeStatement
			}
			return nil
		},
		AfterCommit: func(ctx context.Context, r Receipt) error {
			f.events = append(f.events, "receipt")
			f.receipts++
			if f.trx || ctx.Err() != nil || r.Batch.Next.Number != r.Number || r.Batch.Next.Confirmed != r.CommittedRows {
				t.Error("invalid receipt")
			}
			r.Batch.Next.Key[0][0] = 'y'
			if f.fault == "receipt" {
				return errors.New("ack lost")
			}
			return nil
		},
	}
	return f
}

func (f *tidbFixture) query(q string, a []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(q, "GET_LOCK") || strings.Contains(q, "IS_USED_LOCK") || strings.Contains(q, "RELEASE_LOCK") || strings.Contains(q, "@@server_uuid") {
		f.t.Fatalf("MySQL path reached %s", q)
	}
	switch {
	case q == tidbIdentitySQL:
		id := f.connection
		if (f.prepared > 0 && f.fault == "identity") || (f.fault == "changed" && f.warnings == 2) {
			id++
		}
		zone := f.zone
		if zone == "" {
			zone = "+00:00"
		}
		if f.fault == "zone" {
			zone = "-05:00"
		}
		return mysqlRows("cluster,user,schema,conn,zone,version,auto,quota", []driver.Value{TiDBClusterIdentity, "test@%", "app", id, zone, f.version, int64(1), int64(100 << 20)}), nil
	case q == "SELECT @@global.tidb_mem_oom_action":
		if f.fault == "oom" {
			return mysqlRows("oom", []driver.Value{"log"}), nil
		}
		return mysqlRows("oom", []driver.Value{"cancel"}), nil
	case q == tidbPhysicalSQL:
		kind := "CLUSTERED"
		if f.hidden {
			kind = "NONCLUSTERED"
		}
		id := int64(31)
		if f.prepared > 0 && f.fault == "table" {
			id++
		}
		return mysqlRows("engine,pk,id", []driver.Value{"InnoDB", kind, id}), nil
	case q == tidbSafetySQL:
		fk := int64(0)
		if f.prepared > 0 && f.fault == "foreign" {
			fk++
		}
		return mysqlRows("visible,fk,trigger", []driver.Value{int64(1), fk, int64(0)}), nil
	case strings.HasPrefix(q, tidbColumnsSQL):
		kind, collation := f.timeType, ""
		if f.iso {
			kind = "varchar(32)"
			collation = "utf8mb4_bin"
		}
		if f.fault == "iso_collation" {
			collation = "utf8mb4_general_ci"
		}
		precision := int64(0)
		if kind == "datetime(6)" {
			precision = 6
		}
		tagType := "int"
		if f.prepared > 0 && f.fault == "filter" {
			tagType = "varchar(10)"
		}
		data := [][]driver.Value{{"ts", kind, collation, int64(128), precision, "", "YES", nil, nil}, {"tag", tagType, "", int64(0), int64(0), "", "NO", nil, nil}}
		if f.fault == "shadow" {
			data = append(data, []driver.Value{"_tidb_rowid", "bigint", "", int64(0), int64(0), "", "NO", nil, nil})
		}
		if f.single {
			data = append(data, []driver.Value{"id", "bigint", "", int64(0), int64(0), "", "NO", int64(1), nil})
		} else if !f.hidden {
			keyCollation := "utf8mb4_general_ci"
			if f.prepared > 0 && f.fault == "pk" {
				keyCollation = "utf8mb4_bin"
			}
			data = append(data, []driver.Value{"name", "varchar(16)", keyCollation, int64(64), int64(0), "", "NO", int64(1), nil}, []driver.Value{"id", "bigint unsigned", "", int64(0), int64(0), "", "NO", int64(2), nil})
		}
		return mysqlRows("name,type,coll,size,precision,extra,nullable,seq,prefix", data...), nil
	case strings.Contains(q, "AS sample"):
		if f.fault == "sample" {
			return mysqlRows("ts", []driver.Value{"2025-02-29"}), nil
		}
		return mysqlRows("ts", []driver.Value{"2024-02-29"}), nil
	case strings.Contains(q, " DESC LIMIT 1"):
		f.high++
		if f.fault == "empty" {
			return mysqlRows("name,id"), nil
		}
		if f.single && f.highID != "" {
			return mysqlRows("id", []driver.Value{f.highID}), nil
		}
		if f.hidden || f.single {
			return mysqlRows("id", []driver.Value{"9"}), nil
		}
		return mysqlRows("name,id", []driver.Value{"B", "9"}), nil
	case strings.HasPrefix(q, "EXPLAIN "):
		if f.fault == "filesort" {
			return mysqlRows("id,operator info", []driver.Value{"Limit_1", ""}, []driver.Value{"TopN_2", ""}), nil
		}
		return mysqlRows("id,operator info", []driver.Value{"Limit_1", ""}, []driver.Value{"└─TableRangeScan_2", "keep order:true"}), nil
	case strings.Contains(q, "AS eligible"):
		if f.fault == "count" {
			return nil, errors.New("count unavailable")
		}
		if a[len(a)-1].Value != int64(2) || !strings.Contains(q, "`tag` = ?") {
			f.t.Fatal("count not bounded")
		}
		return mysqlRows("n", []driver.Value{int64(2)}), nil
	case strings.HasSuffix(q, "FOR UPDATE"):
		if want := f.hidden && len(a) == 2; strings.Contains(q, "IGNORE_PLAN_CACHE()") != want {
			f.t.Fatalf("unexpected locking hint: %s", q)
		}
		f.events = append(f.events, "lock")
		if f.hidden || f.single {
			return mysqlRows("_tidb_rowid,ts", f.locked[f.reads-1]...), nil
		}
		return mysqlRows("name,id", f.locked[f.reads-1]...), nil
	case strings.HasPrefix(q, "SELECT /*+ MAX_EXECUTION_TIME("):
		f.events = append(f.events, "read")
		if f.reads == len(f.pages) {
			f.t.Fatal("query after high bound")
		}
		if f.single {
			page := f.pages[f.reads]
			f.reads++
			if strings.Contains(q, "`id`, `ts` FROM") {
				bound := a[len(a)-1].Value.(int64)
				f.scanLimits = append(f.scanLimits, bound)
				if bound > int64(f.req.ISOScanRows) || strings.Contains(q, "`ts` <") {
					f.t.Fatal("invalid scan SQL")
				}
				return mysqlRows("id,ts", page...), nil
			}
			return mysqlRows("id", page...), nil
		}
		if !f.hidden {
			if !strings.Contains(q, "(`name`, `id`) <= (?, ?)") || !strings.HasSuffix(q, "ORDER BY `name`, `id` LIMIT ?") || a[0].Value != "B" || a[1].Value != uint64(9) {
				f.t.Fatal(q, a)
			}
			if f.reads == 1 && (!strings.Contains(q, "(`name`, `id`) > (?, ?)") || a[2].Value != "a" || a[3].Value != uint64(8)) {
				f.t.Fatal("resume", q, a)
			}
		} else if !strings.Contains(q, " USE INDEX ()") || strings.Contains(q, "`ts` <") {
			f.t.Fatal("ISO candidate prefiltered")
		}
		page := f.pages[f.reads]
		f.reads++
		if f.hidden {
			return mysqlRows("id", page...), nil
		}
		return mysqlRows("name,id", page...), nil
	case strings.Contains(q, "PRIVILEGE_TYPE='PROCESS'"):
		if f.fault == "no_process" {
			return mysqlRows("process", []driver.Value{int64(0)}), nil
		}
		return mysqlRows("process", []driver.Value{int64(1)}), nil
	case q == tidbProcesses(13) && len(a) == 0:
		if f.fault == "process_error" {
			return nil, errors.New("process list unavailable")
		}
		count, self := int64(0), int64(1)
		if f.fault == "active" {
			count = 1
		}
		if f.fault == "duplicate_writer" {
			count = 2
		}
		if f.fault == "duplicate_self" {
			self = 2
		}
		if f.fault == "observer" {
			self = 0
		}
		return mysqlRows("present,self", []driver.Value{count, self}), nil
	case q == tidbTransactions(13) && len(a) == 0:
		if f.warnings != 1 {
			f.t.Fatal("expected process warning check before transactions")
		}
		if f.fault == "trx_error" {
			return nil, errors.New("transaction view unavailable")
		}
		n := int64(0)
		if f.fault == "transaction" {
			n++
		}
		return mysqlRows("transactions", []driver.Value{n}), nil
	case q == "SELECT @@warning_count":
		f.warnings++
		if f.fault == fmt.Sprint("diagnostics", f.warnings) {
			return nil, errors.New("warning count unavailable")
		}
		n := int64(0)
		if f.fault == fmt.Sprint("warning", f.warnings) {
			n++
		}
		return mysqlRows("warnings", []driver.Value{n}), nil
	}
	f.t.Fatal("unexpected SQL", q)
	return nil, nil
}

func (f *tidbFixture) exec(q string, a []driver.NamedValue) (driver.Result, error) {
	f.events = append(f.events, "delete")
	f.writes++
	if f.hidden && a[len(a)-1].Value == int64(1) {
		if !strings.HasPrefix(q, "DELETE /*+ IGNORE_PLAN_CACHE() */ FROM ") {
			f.t.Fatalf("single hidden handle reused a delete plan: %s", q)
		}
		q = strings.Replace(q, "/*+ IGNORE_PLAN_CACHE() */ ", "", 1)
	}
	if f.timeType == "bigint(20)" {
		if !f.trx || !strings.HasPrefix(q, "DELETE FROM `app`.`events` WHERE `ts` > 0 AND `ts` < ? AND `tag` = ?") || a[1].Value != int64(42) || !strings.HasSuffix(q, " LIMIT ?") {
			f.t.Fatal(q, a)
		}
		if a[0].Value != f.req.Plan.Spec.unixCutoff() {
			f.t.Fatal(a)
		}
	} else {
		if !f.trx || !strings.HasPrefix(q, "DELETE FROM `app`.`events` WHERE `ts` < ? AND `tag` = ?") || a[1].Value != int64(42) || !strings.HasSuffix(q, " LIMIT ?") {
			f.t.Fatal(q, a)
		}
		if f.iso || f.timeType == "date" {
			if a[0].Value != "2026-01-02" {
				f.t.Fatal(a)
			}
		} else if a[0].Value != "2026-01-02 12:00:00" {
			f.t.Fatal(a)
		}
	}
	if !f.req.Window.Unlimited && !strings.Contains(q, "UTC_TIMESTAMP(6) >= ? AND UTC_TIMESTAMP(6) < ?") {
		f.t.Fatal("missing window")
	}
	if f.fault == "write" || f.fault == "rollback" {
		return nil, errors.New("target unavailable")
	}
	return driver.RowsAffected(f.effects), nil
}

func (f *tidbFixture) setup() error {
	ctx := context.Background()
	e := TiDBEngine{}
	spec := Spec{Strategy: TiDBTuple, Target: tidbTestTarget, TimeColumn: "ts", CutoffUTC: time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC), Filters: []Filter{{Field: "tag", Op: "=", ValueType: "integer", Values: []string{"42"}}}}
	plan, err := e.Plan(ctx, f.conn, spec, CountRequest{Cap: 1, Timeout: time.Second})
	if err != nil {
		return err
	}
	s, err := e.Acquire(ctx, f.conn, plan.Spec.Target, "lease-v1")
	if err != nil {
		return err
	}
	f.req = TiDBRequest{Plan: plan, Writer: s, Binding: Binding{TaskID: "1", RunID: "2", UnitID: "3", Epoch: 1, ApprovedDigest: plan.Digest}, Window: Window{Unlimited: true}, Remaining: Limits{BatchSize: 1, RowsPerSec: 30000, Statement: time.Second, Receipt: time.Second}, NextNumber: 1}
	return nil
}
func (f *tidbFixture) runner() Runner {
	r, err := (TiDBEngine{}).NewRun(context.Background(), f.conn, f.req, f.hooks)
	if err != nil {
		f.t.Fatal(err)
	}
	return r
}

func TestTiDBCompositeCheckpoint(t *testing.T) {
	f := newTiDBFixture(t)
	if err := f.setup(); err != nil {
		t.Fatal(err)
	}
	if f.req.Plan.Count.State != "at_least" || f.req.Plan.Count.Rows != 2 {
		t.Fatal(f.req.Plan.Count)
	}
	n := int64(1)
	f.req.Remaining.Rows = &n
	f.req.Window = Window{Start: time.Now().UTC().Add(-time.Minute), End: time.Now().UTC().Add(time.Minute)}
	run := f.runner()
	n = 0
	out, err := run.Run(context.Background())
	if err != nil || out.Reason != oak.ControlledBudgetReached || out.ConfirmedRows != 1 || out.Ack != Durable || string(out.DurableCursor.Key[0]) != "a" {
		t.Fatal(out, err)
	}
	if !slices.Equal(f.events, []string{"read", "prepare", "begin", "lock", "fence", "delete", "recheck", "commit", "receipt"}) {
		t.Fatal(f.events)
	}
	if _, err = run.Run(context.Background()); !errors.Is(err, oak.ErrExecutorAlreadyRun) {
		t.Fatal(err)
	}
	if err = (TiDBEngine{}).Release(context.Background(), f.conn, f.req.Writer); err != nil {
		t.Fatal(err)
	}
	f.connection++
	f.req.Writer.ConnectionID++
	f.req.Writer.Worker = "lease-v2"
	f.req.Binding.Epoch++
	f.req.NextNumber = 2
	f.req.Confirmed = 1
	f.req.Resume = out.DurableCursor
	n = 10
	out, err = f.runner().Run(context.Background())
	if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 2 || f.high != 1 || f.writes != 2 || f.receipts != 2 {
		t.Fatal(out, err, f.events)
	}
}

func TestTiDBHiddenHandleShrinkingPage(t *testing.T) {
	f := newTiDBFixture(t)
	f.iso, f.hidden = true, true
	f.pages = [][][]driver.Value{{{"-1"}, {"9"}}}
	f.locked = [][][]driver.Value{{{"-1", "2026-01-02"}, {"9", "2026-01-01"}}}
	if err := f.setup(); err != nil {
		t.Fatal(err)
	}
	f.req.Remaining.BatchSize = 2
	out, err := f.runner().Run(context.Background())
	if err != nil || out.ConfirmedRows != 1 || f.writes != 1 || f.receipts != 1 || f.commits != 1 {
		t.Fatal(out, err, f.events)
	}
}

func TestTiDBISOHandle(t *testing.T) {
	f := newTiDBFixture(t)
	f.iso = true
	f.hidden = true
	f.pages = [][][]driver.Value{{{"-1"}}, {{"9"}}}
	f.locked = [][][]driver.Value{{{"-1", "2026-01-02T00:00:00"}}, {{"9", "2026-01-01 23:59:59.999999"}}}
	if err := f.setup(); err != nil {
		t.Fatal(err)
	}
	out, err := f.runner().Run(context.Background())
	if err != nil || out.ConfirmedRows != 1 || f.receipts != 2 || f.writes != 1 || f.commits != 2 || out.DurableCursor.Number != 2 {
		t.Fatal(out, err, f.events)
	}
	for _, v := range []string{"2024-02-29", "2024-02-29 23:59", "2024-02-29T23:59:59.1"} {
		if _, err := tidbParseISO(v); err != nil {
			t.Error(v)
		}
	}
	for _, v := range []string{"2026-02-29", "2026-1-2", "2026-01-01T24:00", "2026-01-02T03:04:05Z", "2026-01-01 00:00:00.1234567"} {
		if _, err := tidbParseISO(v); err == nil {
			t.Error(v)
		}
	}
}

func TestTiDBTypes(t *testing.T) {
	for _, typ := range []string{"date", "timestamp", "datetime(6)"} {
		t.Run(typ, func(t *testing.T) {
			f := newTiDBFixture(t)
			f.timeType = typ
			if err := f.setup(); err != nil {
				t.Fatal(err)
			}
			key, err := tidbValues(f.req.Plan.Plan, [][]byte{[]byte(""), []byte("18446744073709551615")})
			if err != nil || key[1] != uint64(math.MaxUint64) {
				t.Fatal(key, err)
			}
			out, err := f.runner().Run(context.Background())
			if err != nil || out.ConfirmedRows != 2 {
				t.Fatal(out, err)
			}
		})
	}
}

func TestTiDBFailuresNeverReplay(t *testing.T) {
	for _, tc := range []struct {
		fault  string
		effect Effect
		writes int
	}{
		{"identity", NoWrite, 0}, {"table", NoWrite, 0}, {"pk", NoWrite, 0}, {"filter", NoWrite, 0}, {"foreign", NoWrite, 0}, {"lease", NoWrite, 0}, {"registration", NoWrite, 0}, {"filesort", NoWrite, 0},
		{"write", RolledBack, 1}, {"before_commit", RolledBack, 1}, {"rollback", Unknown, 1}, {"commit", Unknown, 1}, {"receipt", Committed, 1},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			f := newTiDBFixture(t)
			if err := f.setup(); err != nil {
				t.Fatal(err)
			}
			f.fault = tc.fault
			out, err := f.runner().Run(context.Background())
			if err == nil || out.Effect != tc.effect || f.writes != tc.writes || out.DurableCursor != nil || out.ConfirmedRows != 0 || f.reads > 1 {
				t.Fatal(out, err, f.events)
			}
			if out.Effect == Unknown && (!errors.Is(err, ErrCommitUnknown) || out.Reason != oak.ControlledUnknown) {
				t.Fatal(err)
			}
			if out.Effect == Committed {
				if out.Ack != Unconfirmed || f.receipts != 1 || out.CommittedRows != 1 || !errors.Is(err, ErrReceipt) {
					t.Fatal(out, err)
				}
			} else if f.receipts != 0 || out.CommittedRows != 0 {
				t.Fatal(out)
			}
		})
	}
}

func TestTiDBAdmissionAndCursor(t *testing.T) {
	for _, fault := range []string{"sample", "iso_collation", "shadow", "version", "zone", "oom", "count", "filesort"} {
		t.Run(fault, func(t *testing.T) {
			f := newTiDBFixture(t)
			f.fault = fault
			f.iso = fault == "sample" || fault == "iso_collation"
			if fault == "version" {
				f.version = "8.0.31"
			}
			if err := f.setup(); err == nil || f.writes != 0 {
				t.Fatal(err)
			}
		})
	}
	for _, fault := range []string{"high", "digest", "checkpoint", "permission", "window", "rate", "lease", "strategy"} {
		t.Run(fault, func(t *testing.T) {
			f := newTiDBFixture(t)
			if err := f.setup(); err != nil {
				t.Fatal(err)
			}
			switch fault {
			case "high":
				f.req.Plan.HighKey[1][0] = '0'
			case "digest":
				f.req.Binding.ApprovedDigest = "other"
			case "checkpoint":
				f.req.NextNumber = 2
			case "permission":
				f.hooks.BeforeCommit = nil
			case "window":
				f.req.Window = Window{}
			case "rate":
				f.req.Remaining.RowsPerSec = 30001
			case "lease":
				f.req.Writer.Worker = ""
			case "strategy":
				f.req.Plan.Spec.Strategy = MySQLTime
			}
			if run, err := (TiDBEngine{}).NewRun(context.Background(), f.conn, f.req, f.hooks); run != nil || err == nil || f.writes != 0 {
				t.Fatal(run, err)
			}
		})
	}
}

func TestTiDBNoWriteBounds(t *testing.T) {
	for _, fault := range []string{"stopped", "zero", "expired", "empty", "invalid_iso", "duplicate_lock", "out_of_order", "over_high"} {
		t.Run(fault, func(t *testing.T) {
			f := newTiDBFixture(t)
			f.fault = fault
			if fault == "invalid_iso" || fault == "over_high" || fault == "out_of_order" {
				f.hidden = true
				f.iso = true
				f.pages = [][][]driver.Value{{{"1"}}}
				f.locked = [][][]driver.Value{{{"1", "2026-02-29"}}}
			}
			if err := f.setup(); err != nil {
				t.Fatal(err)
			}
			switch fault {
			case "zero":
				f.req.Remaining.Rows = new(int64)
			case "expired":
				f.req.Window = Window{Start: time.Now().UTC().Add(-time.Hour), End: time.Now().UTC().Add(-time.Minute)}
			case "duplicate_lock":
				f.locked = [][][]driver.Value{{{"a", "8"}, {"a", "8"}}}
			case "out_of_order":
				f.req.Remaining.BatchSize = 2
				f.pages = [][][]driver.Value{{{"5"}, {"2"}}}
			case "over_high":
				f.pages = [][][]driver.Value{{{"10"}}}
			}
			r := f.runner()
			if fault == "stopped" {
				r.Stop()
				r.Stop()
			}
			out, err := r.Run(context.Background())
			if f.writes != 0 || out.Effect != NoWrite || out.ConfirmedRows != 0 || f.receipts != 0 {
				t.Fatal(out, err)
			}
			if fault == "empty" || fault == "zero" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil {
				t.Fatal("expected refusal")
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := r.Wait(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTiDBStopProbeUnsignedID(t *testing.T) {
	const id = ^uint64(0)
	if tidbProcesses(id) != "SELECT COUNT(CASE WHEN ID=18446744073709551615 THEN 1 END),COUNT(CASE WHEN ID=CONNECTION_ID() THEN 1 END) FROM information_schema.CLUSTER_PROCESSLIST WHERE ID IN (18446744073709551615,CONNECTION_ID())" {
		t.Fatal("expected an unsigned writer ID and live observer in the same cluster query")
	}
	if tidbTransactions(id) != "SELECT COUNT(*) FROM information_schema.CLUSTER_TIDB_TRX WHERE SESSION_ID=18446744073709551615" {
		t.Fatal("expected the same unsigned writer ID in the transaction query")
	}
}

func TestTiDBIndependentStop(t *testing.T) {
	for _, tc := range []struct {
		fault, state, basis string
		checks              int
	}{
		{"clean", "stopped", "cluster_session_and_transaction_absent", 2},
		{"active", "active", "writer_present", 1},
		{"transaction", "active", "transaction_present", 2},
		{"warning1", "inconclusive", "process_list", 1},
		{"warning2", "inconclusive", "transactions", 2},
		{"diagnostics1", "inconclusive", "process_list", 1},
		{"diagnostics2", "inconclusive", "transactions", 2},
		{"observer", "inconclusive", "process_list", 1},
		{"reused", "inconclusive", "observer_identity", 0},
		{"changed", "inconclusive", "identity_changed", 2},
		{"no_process", "inconclusive", "visibility", 0},
		{"duplicate_writer", "inconclusive", "process_list", 1},
		{"duplicate_self", "inconclusive", "process_list", 1},
		{"process_error", "inconclusive", "process_list", 0},
		{"trx_error", "inconclusive", "transactions", 1},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			f := newTiDBFixture(t)
			if err := f.setup(); err != nil {
				t.Fatal(err)
			}
			o := newTiDBFixture(t)
			o.fault = tc.fault
			if tc.fault != "reused" {
				o.connection++
			}
			proof, err := (TiDBEngine{}).VerifyStopped(context.Background(), o.conn, Prior{Binding: f.req.Binding, Writers: []Session{f.req.Writer}})
			if proof.State != tc.state || len(proof.Evidence) != 1 || proof.Evidence[0].ObservedAt.IsZero() ||
				proof.Evidence[0].Basis != tc.basis || o.warnings != tc.checks || (tc.state == "inconclusive") != (err != nil) || err != nil && !errors.Is(err, ErrStopProof) {
				t.Fatal(proof, err)
			}
		})
	}
}

func isoScanFixture(t *testing.T, pages ...[][]driver.Value) *tidbFixture {
	t.Helper()
	f := newTiDBFixture(t)
	f.iso, f.single = true, true
	f.pages, f.locked = pages, pages
	if err := f.setup(); err != nil {
		t.Fatal(err)
	}
	f.req.ISOScanRows = 5000
	return f
}

func TestTiDBISOScan(t *testing.T) {
	const old = "2000-01-01"
	const fresh = "2026-01-02"
	t.Run("empty_then_match", func(t *testing.T) {
		f := isoScanFixture(t, [][]driver.Value{{"1", fresh}, {"2", nil}}, [][]driver.Value{{"9", old}})
		out, err := f.runner().Run(context.Background())
		if err != nil || f.commits != 1 || f.writes != 1 || f.receipts != 2 || out.ConfirmedRows != 1 || out.DurableCursor.Number != 2 {
			t.Fatal(out, err, f.events)
		}
	})
	t.Run("resume_without_skipping", func(t *testing.T) {
		f := isoScanFixture(t, [][]driver.Value{{"1", fresh}, {"2", old}, {"9", old}}, [][]driver.Value{{"9"}})
		f.locked = [][][]driver.Value{{{"2", old}}, {{"9", old}}}
		n := int64(1)
		f.req.Remaining.Rows = &n
		out, err := f.runner().Run(context.Background())
		if err != nil || out.ConfirmedRows != 1 || string(out.DurableCursor.Key[0]) != "2" {
			t.Fatal(out, err)
		}
		f.req.Resume = out.DurableCursor
		f.req.NextNumber = 2
		f.req.Confirmed = 1
		f.req.ISOScanRows = 0
		out, err = f.runner().Run(context.Background())
		if err != nil || out.ConfirmedRows != 2 || f.writes != 2 || string(out.DurableCursor.Key[0]) != "9" {
			t.Fatal(out, err)
		}
	})
	t.Run("changed_under_lock", func(t *testing.T) {
		f := isoScanFixture(t, [][]driver.Value{{"9", old}})
		f.locked = [][][]driver.Value{{{"9", fresh}}}
		out, err := f.runner().Run(context.Background())
		if err != nil || f.commits != 1 || f.writes != 0 || out.ConfirmedRows != 0 {
			t.Fatal(out, err)
		}
	})
	for _, fault := range []string{"invalid", "receipt", "lease", "before_commit", "commit", "backwards"} {
		t.Run(fault, func(t *testing.T) {
			f := isoScanFixture(t, [][]driver.Value{{"9", fresh}})
			f.fault = fault
			switch fault {
			case "invalid":
				f.pages[0][0][1] = "2999-02-30"
			case "commit":
				f.pages[0][0][1] = old
			case "backwards":
				f.pages[0] = append(f.pages[0], []driver.Value{"8", fresh})
			}
			out, err := f.runner().Run(context.Background())
			if err == nil || out.DurableCursor != nil || f.reads != 1 || (fault == "commit" && (!errors.Is(err, ErrCommitUnknown) || f.receipts != 0 || f.commits != 1)) || (fault != "commit" && (f.commits != 0 || f.writes != 0)) || (fault == "invalid" && !errors.Is(err, ErrTiDBISODate)) {
				t.Fatal(out, err, f.events)
			}
		})
	}
}

func TestTiDBISOScanSparseCost(t *testing.T) {
	// 117 original full, nonmatching pages followed by one eligible row.
	const empty = 117 * 500
	for _, size := range []int{0, 5000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			f := newTiDBFixture(t)
			f.iso, f.single, f.highID = true, true, fmt.Sprint(empty+1)
			f.pages, f.locked = nil, nil
			pageSize := max(500, size)
			for i := 1; i <= empty+1; i += pageSize {
				var page, locks [][]driver.Value
				for j := i; j < min(i+pageSize, empty+2); j++ {
					date := "2026-01-03"
					if j > empty {
						date = "2025-01-01"
					}
					key := fmt.Sprint(j)
					if size == 0 {
						page = append(page, []driver.Value{key})
					} else {
						page = append(page, []driver.Value{key, date})
					}
					if size == 0 || j > empty {
						locks = append(locks, []driver.Value{key, date})
					}
				}
				f.pages = append(f.pages, page)
				f.locked = append(f.locked, locks)
			}
			if err := f.setup(); err != nil {
				t.Fatal(err)
			}
			f.req.ISOScanRows = size
			f.req.Remaining.BatchSize = 500
			out, err := f.runner().Run(context.Background())
			t.Logf("reads=%d receipts=%d transactions=%d deletes=%d", f.reads, f.receipts, f.commits, f.writes)
			reads, tx := 118, 118
			if size > 0 {
				reads, tx = 12, 1
			}
			if err != nil || out.ConfirmedRows != 1 || f.reads != reads || f.receipts != reads || f.commits != tx || f.writes != 1 || string(out.DurableCursor.Key[0]) != f.highID {
				t.Fatal(out, err)
			}
		})
	}
}

func TestTiDBISOScanDense(t *testing.T) {
	const old = "2025-01-01"
	f := isoScanFixture(t, [][]driver.Value{{"1", old}, {"2", old}, {"9", old}}, [][]driver.Value{{"2", old}}, [][]driver.Value{{"9", old}})
	f.locked = [][][]driver.Value{{{"1", old}}, {{"2", old}}, {{"9", old}}}
	out, err := f.runner().Run(context.Background())
	if err != nil || !slices.Equal(f.scanLimits, []int64{5000, 1, 1}) || out.ConfirmedRows != 3 || f.commits != 3 {
		t.Fatal(out, err, f.scanLimits)
	}
}

func TestTiDBISOScanReceiptLoss(t *testing.T) {
	f := isoScanFixture(t, [][]driver.Value{{"4", nil}}, [][]driver.Value{{"9", nil}})
	ack := f.hooks.AfterCommit
	f.hooks.AfterCommit = func(ctx context.Context, r Receipt) error {
		if r.Number == 2 {
			return errors.New("no ack")
		}
		return ack(ctx, r)
	}
	out, err := f.runner().Run(context.Background())
	if !errors.Is(err, ErrReceipt) || out.Ack != Unconfirmed || out.Effect != NoWrite || out.DurableCursor == nil || string(out.DurableCursor.Key[0]) != "4" || f.commits != 0 {
		t.Fatal(out, err)
	}
}

func TestTiDBISOScanGuardAndRollback(t *testing.T) {
	t.Run("invalid_at_lock", func(t *testing.T) {
		f := isoScanFixture(t, [][]driver.Value{{"9", "2025-01-01"}})
		f.locked = [][][]driver.Value{{{"9", "2025-02-29"}}}
		out, err := f.runner().Run(context.Background())
		if !errors.Is(err, ErrTiDBISODate) || out.DurableCursor != nil || f.rollbacks != 1 || f.receipts != 0 || f.writes != 0 {
			t.Fatal(out, err)
		}
	})
	t.Run("empty_checkpoint_old_reader", func(t *testing.T) {
		f := isoScanFixture(t, [][]driver.Value{{"4", nil}}, [][]driver.Value{{"9"}})
		f.locked = [][][]driver.Value{nil, {{"9", "2025-01-01"}}}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ack := f.hooks.AfterCommit
		f.hooks.AfterCommit = func(ctx context.Context, r Receipt) error { cancel(); return ack(ctx, r) }
		out, err := f.runner().Run(ctx)
		if !errors.Is(err, context.Canceled) || out.DurableCursor == nil || string(out.DurableCursor.Key[0]) != "4" || f.commits != 0 || f.receipts != 1 {
			t.Fatal(out, err)
		}
		f.req.Resume = out.DurableCursor
		f.req.NextNumber = 2
		f.req.ISOScanRows = 0
		f.hooks.AfterCommit = ack
		out, err = f.runner().Run(context.Background())
		if err != nil || out.ConfirmedRows != 1 || f.receipts != 2 || f.writes != 1 || out.DurableCursor.Number != 2 {
			t.Fatal(out, err)
		}
	})
	t.Run("over_limit", func(t *testing.T) {
		f := isoScanFixture(t)
		f.req.ISOScanRows = 5001
		if _, err := (TiDBEngine{}).NewRun(context.Background(), f.conn, f.req, f.hooks); !errors.Is(err, ErrBudget) {
			t.Fatal(err)
		}
	})
}

func TestTiDBBoundedISOPrefix(t *testing.T) {
	const fresh = "2026-01-02"
	const old = "2025-12-31"
	for _, tc := range []struct {
		name  string
		page  [][]driver.Value
		state string
		rows  int64
		want  error
	}{
		{"zero_is_lower_bound", [][]driver.Value{{"1", nil}, {"2", fresh}}, "at_least", 0, nil},
		{"high_seen_zero", [][]driver.Value{{"1", fresh}, {"9", nil}}, "exact", 0, nil},
		{"sparse", [][]driver.Value{{"1", old}, {"4", fresh}}, "at_least", 1, nil},
		{"count_cap", [][]driver.Value{{"1", old}, {"9", old}}, "at_least", 2, nil},
		{"over_limit", [][]driver.Value{{"1", old}, {"2", old}, {"9", fresh}}, "", 0, ErrCount},
		{"invalid_after_match", [][]driver.Value{{"1", old}, {"9", "2099-02-29"}}, "", 0, ErrTiDBISODate},
		{"over_high", [][]driver.Value{{"10", fresh}}, "", 0, ErrCount},
		{"duplicate", [][]driver.Value{{"2", fresh}, {"2", fresh}}, "", 0, ErrCount},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTiDBFixture(t)
			f.single, f.iso = true, true
			f.req.ISOScanRows = 2
			f.pages = [][][]driver.Value{tc.page}
			spec := Spec{Strategy: TiDBTuple, Target: tidbTestTarget, TimeColumn: "ts", CutoffUTC: time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)}
			p, err := (TiDBEngine{}).PlanWithISOPrefix(context.Background(), f.conn, spec, CountRequest{Cap: 1, Timeout: time.Second}, 2)
			if !errors.Is(err, tc.want) || f.reads != 1 || f.high != 1 || f.commits != 0 || f.writes != 0 || !slices.Equal(f.scanLimits, []int64{2}) {
				t.Fatal(err, f.events)
			}
			if tc.want == nil && (p.Count.State != tc.state || p.Count.Rows != tc.rows || p.Digest == "") {
				t.Fatal(p.Count)
			}
		})
	}
}

func TestTiDBUnixContract(t *testing.T) {
	ctx := context.Background()
	e := TiDBEngine{}
	for _, rule := range []string{UnixSeconds, UnixMilliseconds} {
		t.Run(rule, func(t *testing.T) {
			f := newTiDBFixture(t)
			f.zone = "+08:00"
			f.timeType = "bigint(20)"
			cutoff := time.Date(2026, 3, 15, 8, 30, 0, 0, time.UTC)
			if rule == UnixMilliseconds {
				cutoff = cutoff.Add(456 * time.Millisecond)
			}
			spec := Spec{
				Strategy:   TiDBTuple,
				Target:     Target{Resource: "fixture", ServerUUID: TiDBClusterIdentity, Schema: "app", Table: "events", TimeRule: rule},
				TimeColumn: "ts",
				CutoffUTC:  cutoff,
				Filters:    []Filter{{Field: "tag", Op: "=", ValueType: "integer", Values: []string{"42"}}},
			}
			p, err := e.Plan(ctx, f.conn, spec, CountRequest{Cap: 1, Timeout: time.Second})
			if err != nil || p.Version != string(TiDBTuple) || p.Digest == "" {
				t.Fatalf("plan failed: p=%+v err=%v", p, err)
			}
			stmt, args, err := tidbSelect(p, nil, 10, false, false)
			if err != nil || !strings.Contains(stmt, "`ts` > 0 AND `ts` < ?") {
				t.Fatalf("unexpected select SQL: %q err=%v", stmt, err)
			}
			if args[2] != spec.unixCutoff() {
				t.Fatalf("unexpected unix cutoff arg: got %v want %d", args[2], spec.unixCutoff())
			}

			// Unit change must produce a distinct digest.
			otherSpec := spec
			if rule == UnixSeconds {
				otherSpec.Target.TimeRule = UnixMilliseconds
			} else {
				otherSpec.Target.TimeRule = UnixSeconds
				otherSpec.CutoffUTC = cutoff.Truncate(time.Second)
			}
			otherPlan, err := e.Plan(ctx, f.conn, otherSpec, CountRequest{Cap: 1, Timeout: time.Second})
			if err != nil || otherPlan.Digest == p.Digest {
				t.Fatalf("expected distinct digest across unix units: err=%v", err)
			}

			// Non-+08:00 session must be rejected for Unix rules.
			f.zone = "+00:00"
			if _, err := e.Plan(ctx, f.conn, spec, CountRequest{Cap: 1, Timeout: time.Second}); !errors.Is(err, ErrIdentity) {
				t.Fatalf("expected ErrIdentity for +00:00 unix session, got %v", err)
			}
			f.zone = "+08:00"

			// Non-BIGINT column must be rejected under Unix rule.
			for _, badType := range []string{"int(11)", "datetime(6)", "timestamp", "date", "varchar(32)", "decimal(20,0)"} {
				f.timeType = badType
				if _, err := e.Plan(ctx, f.conn, spec, CountRequest{Cap: 1, Timeout: time.Second}); !errors.Is(err, ErrStructure) {
					t.Fatalf("expected ErrStructure for %s under %s, got %v", badType, rule, err)
				}
			}
			f.timeType = "bigint(20)"

			// BIGINT under non-Unix rule must be rejected.
			for _, nonUnix := range []string{"", Beijing, BeijingCalendar, BeijingUTCDatetime} {
				bad := spec
				bad.Target.TimeRule = nonUnix
				bad.CutoffUTC = cutoff.Truncate(time.Second)
				if _, err := e.Plan(ctx, f.conn, bad, CountRequest{Cap: 1, Timeout: time.Second}); !errors.Is(err, ErrStructure) && !errors.Is(err, ErrIdentity) {
					t.Fatalf("expected rejection for bigint with rule %q, got %v", nonUnix, err)
				}
			}

			// Sub-second cutoff rejected for UnixSeconds; sub-millisecond rejected for UnixMilliseconds.
			badFrac := spec
			if rule == UnixSeconds {
				badFrac.CutoffUTC = cutoff.Add(time.Millisecond)
			} else {
				badFrac.CutoffUTC = cutoff.Add(time.Microsecond)
			}
			if tidbValidSpec(badFrac) {
				t.Fatalf("accepted invalid fractional cutoff for %s", rule)
			}

			// Execute one full run with scripted fixture.
			writer, err := e.Acquire(ctx, f.conn, p.Spec.Target, "lease-unix")
			if err != nil {
				t.Fatal(err)
			}
			f.req = TiDBRequest{
				Binding:    Binding{TaskID: "t1", RunID: "r1", UnitID: "u1", Epoch: 1, ApprovedDigest: p.Digest},
				Plan:       p,
				Writer:     writer,
				Window:     Window{Unlimited: true},
				Remaining:  Limits{BatchSize: 1, RowsPerSec: 100, Statement: time.Second, Receipt: time.Second},
				NextNumber: 1,
			}
			out, err := f.runner().Run(ctx)
			if err != nil || out.ConfirmedRows != 2 || out.DurableCursor == nil || !out.DurableCursor.TimeUTC.IsZero() || out.DurableCursor.TimeRule != "" || out.DurableCursor.UnixTime != "" {
				t.Fatalf("unexpected unix run result: out=%+v err=%v", out, err)
			}
		})
	}
}
