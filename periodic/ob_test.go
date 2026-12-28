package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

type closeErrRows struct {
	driver.Rows
	err error
}

func (r closeErrRows) Close() error {
	_ = r.Rows.Close()
	return r.err
}

type obFixture struct {
	tag                           string
	proxy                         bool
	writers, partitions           int
	onPin                         func()
	deleteResult                  func(int64) (driver.Result, error)
	commitError                   func(int64) error
	txLimitMicros                 int64
	maxKey                        int64
	driftWriter                   int64
	emptyPartition                string
	deleteRollbacks               atomic.Int32
	probe                         func(int64, string, bool) error
	t                             *testing.T
	engine                        OBEngine
	req                           OBRequest
	hooks                         OBHooks
	conns                         []*sql.Conn
	fault                         string
	calls                         []int
	receipts                      []Receipt
	writes, active, peak, commits atomic.Int32
	rendezvous                    chan struct{}
}

func (f *obFixture) obConn(id int64, partitioned bool) *sql.Conn {
	tag := f.tag
	if tag == "" {
		tag = "001"
	}
	var inTx, pinned, participant, executed, markerDropped bool
	var lastQuery string
	var probes int
	s := &mysqlScript{}
	var isolation driver.IsolationLevel
	s.beginOpts = func(opts driver.TxOptions) error {
		participant, executed, markerDropped, probes = false, false, false, 0
		isolation = opts.Isolation
		if opts.ReadOnly {
			return errors.New("unexpected read-only")
		}
		return nil
	}
	s.begin = func() error {
		switch f.fault {
		case "probe_begin":
			return &mysql.MySQLError{Number: 4012, Message: "private begin"}
		case "probe_deadline":
			return fmt.Errorf("private deadline: %w", context.DeadlineExceeded)
		case "probe_cancel":
			return context.Canceled
		case "probe_unknown":
			return errors.Join(ErrRollback, ErrCommitUnknown)
		}
		inTx = true
		pinned = false
		return nil
	}
	s.rollback = func() error {
		if executed {
			f.deleteRollbacks.Add(1)
			if f.fault == "panic_rollback" || f.fault == "panic_route_rollback" {
				panic("private rollback panic")
			}
		}
		if pinned && !executed && f.fault == "panic_admit_rollback" {
			panic("private rollback panic")
		}
		inTx = false
		if f.fault == "probe_rollback" || f.fault == "probe_both" || f.fault == "peer_rollback" && id == 2 {
			return errors.New("private rollback error")
		}
		if pinned && (f.fault == "pin_rollback" || f.fault == "rollback" || f.fault == "commit_drift_rollback" || f.fault == "commit_tx_changed_rollback") {
			return errors.New("rollback failed")
		}
		return nil
	}
	s.commit = func() error {
		inTx = false
		f.commits.Add(1)
		if f.fault == "panic_commit" {
			panic("private commit panic")
		}
		if f.commitError != nil {
			return f.commitError(id)
		}
		if id == 1 && (f.fault == "commit" || f.fault == "commit_and_probe") {
			return errors.New("private")
		}
		return nil
	}
	s.exec = func(q string, args []driver.NamedValue) (driver.Result, error) {
		executed = true
		f.writes.Add(1)
		if !inTx || !strings.Contains(q, "DELETE /*+ PARALLEL(1) */") || !strings.Contains(q, "`ts` < ? AND `tenant` = ?") || !strings.Contains(q, "UTC_TIMESTAMP(6) >= ?") || !strings.Contains(q, "UTC_TIMESTAMP(6) < ?") || args[1].Value != int64(5) {
			f.t.Errorf("unsafe write %s", q)
		}
		if partitioned && (!strings.Contains(q, "PARTITION (`p") || !strings.Contains(q, "(`id`,`tag`) IN ((?,?))") || args[3].Value != tag) {
			f.t.Errorf("bad partition write %s %v", q, args)
		}
		if f.rendezvous != nil {
			now := f.active.Add(1)
			if now == int32(f.writers) {
				f.peak.Store(now)
				close(f.rendezvous)
			}
			select {
			case <-f.rendezvous:
			case <-time.After(time.Second):
				f.t.Error("no overlapping writes")
			}
			f.active.Add(-1)
		}
		if f.deleteResult != nil {
			return f.deleteResult(id)
		}
		if f.fault == "rollback" || f.fault == "write" {
			return nil, errors.New("private")
		}
		if f.fault == "partial" {
			return driver.RowsAffected(0), nil
		}
		return driver.RowsAffected(1), nil
	}
	s.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
		previous := lastQuery
		lastQuery = q
		if f.probe != nil {
			if err := f.probe(id, q, inTx); err != nil {
				return nil, err
			}
		}
		row := func(v ...driver.Value) (driver.Rows, error) {
			return mysqlRows(strings.Repeat("x,", len(v)-1)+"x", v), nil
		}
		switch {
		case strings.HasPrefix(q, "SHOW VARIABLES"):
			return row("ob_compatibility_mode", "MYSQL")
		case q == obTxStateSQL:
			backend := id
			if pinned && (f.fault == "switch" || f.fault == "switch_drop") {
				backend += 10
			}
			if pinned && f.fault == "duplicate_backend" {
				backend = 11
			}
			name := "READ-COMMITTED"
			switch f.fault {
			case "unknown_isolation":
				name = "unknown"
			case "changed_isolation":
				if inTx {
					name = "REPEATABLE-READ"
				}
			case "pin_backend_drift":
				if inTx {
					backend++
				}
			case "repeatable":
				name = "REPEATABLE-READ"
			case "serial":
				name = "SERIALIZABLE"
			}
			if inTx && f.fault != "changed_isolation" {
				want := map[string]sql.IsolationLevel{"READ-COMMITTED": sql.LevelReadCommitted, "REPEATABLE-READ": sql.LevelRepeatableRead, "SERIALIZABLE": sql.LevelSerializable}[name]
				if sql.IsolationLevel(isolation) != want {
					f.t.Errorf("isolation=%d, expected %s", isolation, name)
				}
			}
			txid, state := int64(0), ""
			if inTx {
				txid, state = id+1000, "ACTIVE"
			}
			switch f.fault {
			case "stale_tx":
				if !inTx {
					txid, state = 1001, "ACTIVE"
				}
			case "missing_tx":
				txid = 0
			case "ended_tx":
				state = ""
			case "probe_backend_both":
				if inTx && probes > 0 {
					backend++
				}
			case "probe_iso_both":
				if inTx && probes > 0 {
					name = "REPEATABLE-READ"
				}
			case "tx_changed", "probe_tx_both":
				if inTx && probes > 0 {
					txid++
				}
			case "commit_tx_changed", "commit_tx_changed_rollback":
				if executed {
					txid++
				}
			case "multiple_states":
				v := []driver.Value{name, backend, txid, state}
				return mysqlRows("iso,id,tx,state", v, v), nil
			}
			return row(name, backend, txid, state)
		case q == obTxMarkerSQL:
			const columns = "variable_name,value,info,modified_type,sys_variable_flag"
			val := "0"
			if inTx && isolation != 0 && !markerDropped {
				val = "1"
			}
			v := []driver.Value{"ob_proxy_set_trx_executed", val, "sys var", "cold modified vars", " && invisible && session_scope && readonly"}
			if inTx && probes > 0 {
				switch f.fault {
				case "probe_null":
					v[1] = nil
				case "probe_zero", "probe_tx_both", "probe_backend_both", "probe_iso_both":
					v[1] = "0"
				case "probe_other":
					v[1] = "01"
				case "probe_wrongrow":
					v[0] = "obXproxyXsetXtrxXexecuted"
					v[1] = "0"
					v[2] = "user var"
					v[3] = "private"
				case "probe_duplicate":
					return mysqlRows(columns, v, v), nil
				case "probe_late":
					return nil, &mysql.MySQLError{Number: 4012, Message: "private"}
				}
			}
			switch f.fault {
			case "pending_transaction":
				v[1] = "1"
			case "ignored_options":
				v[1] = "0"
			case "commit_binding_lost":
				if executed {
					v[1] = "0"
				}
			case "lost_binding":
				if probes > 0 && inTx {
					v[1] = "0"
				}
			case "binding_error":
				return nil, &mysql.MySQLError{Number: 4012, Message: "private binding"}
			case "binding_missing":
				v[1] = nil
			case "marker_empty":
				return mysqlRows(columns), nil
			case "marker_duplicate":
				return mysqlRows(columns, v, v), nil
			case "marker_user":
				v[2] = "user var"
			case "marker_wildcard":
				v[0] = "obXproxyXsetXtrxXexecuted"
			case "marker_malformed":
				v[1] = "01"
			case "marker_flags":
				v[4] = " && session_scope"
			case "commit_marker_error":
				if executed {
					return nil, &mysql.MySQLError{Number: 4016, Message: "private marker"}
				}
			}
			return mysqlRows(columns, v), nil
		case q == obRouteSQL:
			if f.fault == "panic_route_init" || f.fault == "panic_bound_init" {
				panic("private route probe")
			}
			if f.fault == "acquire_mismatch" {
				return row(id+1, 1, id+100)
			}
			if f.fault == "probe_both" {
				return nil, &mysql.MySQLError{Number: 4012, Message: "private route"}
			}
			if f.fault == "init_proxy" {
				return row(id, 1, id+200)
			}
			if f.fault == "outside" && !inTx {
				return nil, errors.New("unpinned warning probe")
			}
			backend := id
			if participant {
				backend += 20
			}
			if pinned {
				probes++
				if !executed && ((probes == 1 && f.fault == "panic_admit") || (probes == 2 && f.fault == "panic_prewrite")) {
					panic("private pre-delete query")
				}
				if !executed && f.fault == "panic_admit_rollback" {
					return nil, errors.New("private admission")
				}
				if executed && f.fault == "panic_route_rollback" {
					return nil, &mysql.MySQLError{Number: 4016, Message: "private drift"}
				}
				if executed && f.fault == "commit_and_probe" && id == 2 {
					return nil, &mysql.MySQLError{Number: 4016, Message: "private second probe"}
				}
				if executed && f.driftWriter == id {
					return row(backend+1, 1, id+100)
				}
				switch f.fault {
				case "commit_drift", "commit_drift_rollback":
					if executed {
						return row(backend+1, 1, id+100)
					}
				case "panic_query":
					if executed {
						panic("private query panic")
					}
				case "probe_panic":
					if executed {
						return nil, panicProbeError{}
					}
				case "commit_probe_error":
					if executed {
						return nil, &mysql.MySQLError{Number: 4012, Message: "private commit"}
					}
				case "duplicate_backend":
					return row(int64(11), 1, id+100)
				case "late_timeout":
					if probes > 1 {
						return nil, &mysql.MySQLError{Number: 4012, Message: "private timeout"}
					}
				case "route_timeout":
					return nil, &mysql.MySQLError{Number: 4012, Message: "private route text"}
				case "backend_mismatch":
					return row(backend+1, 1, id+100)
				case "collision":
					return row(backend, 2, id+100)
				case "missing":
					return row(backend, 1, nil)
				case "proxy_drift":
					return row(backend, 1, id+200)
				case "late_drift":
					if probes > 1 {
						return row(backend+10, 1, id+100)
					}
				}
			}
			if pinned && (f.fault == "switch" || f.fault == "switch_drop") {
				backend += 10
			}
			proxy := int64(0)
			if id < 99 && f.proxy {
				proxy = id + 100
			}
			return row(backend, 1, proxy)
		case q == obIdentitySQL:
			if pinned && f.fault == "duplicate_backend" {
				return row("5.7.25-OceanBase_CE-v4.3.5.6", int64(1002), "test@%", "app", int64(11), int64(1), "")
			}
			if pinned && (f.fault == "switch" || f.fault == "switch_drop") {
				return row("5.7.25-OceanBase_CE-v4.3.5.6", int64(1002), "test@%", "app", id+10, int64(1), "")
			}
			tenant := int64(1002)
			if f.fault == "tenant" {
				tenant++
			}
			return row("5.7.25-OceanBase_CE-v4.3.5.6", tenant, "test@%", "app", id, int64(1), "")
		case q == obTenantSQL:
			if f.fault == "tenant_read" && len(f.calls) > 0 {
				return nil, &mysql.MySQLError{Number: 4012, Message: "private"}
			}
			if f.fault == "catalog" {
				return nil, errors.New("private")
			}
			return row(1)
		case q == obLimitsSQL:
			if f.txLimitMicros > 0 {
				return row("+00:00", int64(3000000), f.txLimitMicros, int64(3000000), int64(1000000), int64(1))
			}
			if (f.fault == "autocommit" && len(f.calls) > 0) || (f.fault == "autocommit_intx" && inTx) {
				return row("+00:00", int64(3000000), int64(3000000), int64(3000000), int64(1000000), int64(0))
			}
			return row("+00:00", int64(3000000), int64(3000000), int64(3000000), int64(1000000), int64(1))
		case q == obTableIDSQL:
			if len(args) != 4 || args[0].Value != args[2].Value || args[1].Value != args[3].Value || args[0].Value != "app" || args[1].Value != "events" {
				return nil, errors.New("incorrect table lookup arguments")
			}
			// ODP can send a table lookup to a participant. CONNECTION_ID()
			// then follows that server session, even on the same sql.Tx.
			if pinned && (f.fault == "metadata_route" && isolation == 0 || f.fault == "ignored_pin") {
				participant = true
			}
			if inTx && f.fault == "tableid_drops_marker" {
				markerDropped = true
			}
			if (f.fault == "table" && len(f.calls) > 0) || (f.fault == "table_intx" && inTx) {
				return row(int64(111))
			}
			return row(int64(42))
		case q == "SELECT CURRENT_USER()":
			return row("test@%")
		case q == obPlanSafetyQuery:
			if inTx && (f.fault == "safety_drops_marker" || f.fault == "switch_drop") {
				markerDropped = true
			}
			if (f.fault == "trigger" && len(f.calls) > 0) || (f.fault == "trigger_intx" && inTx) {
				return row(1, 1, 1, 0)
			}
			return row(1, 1, 0, 0)
		case q == obColumnsSQL:
			data := [][]driver.Value{{"id", "bigint unsigned", "PRI", "NO", "", "", 0, 0}, {"ts", "datetime(6)", "", "NO", "", "", 0, 6}, {"tenant", "int", "", "NO", "", "", 0, 0}}
			if partitioned {
				if f.tag != "" {
					data = append(data, []driver.Value{"tag", "varchar(200)", "PRI", "NO", "", "utf8mb4_general_ci", 800, 0})
				} else {
					data = append(data, []driver.Value{"tag", "varchar(10)", "PRI", "NO", "", "utf8mb4_bin", 40, 0})
				}
			}
			return mysqlRows("name,type,key,null,extra,collation,bytes,precision", data...), nil
		case q == obPrimarySQL:
			data := [][]driver.Value{{1, "id", nil, "A"}}
			if partitioned {
				data = append(data, []driver.Value{2, "tag", nil, "A"})
			}
			return mysqlRows("seq,col,prefix,direction", data...), nil
		case q == obLocalIndexSQL:
			if f.fault == "no_local_index" {
				return mysqlRows("idx"), nil
			}
			if f.fault == "multi_local_index" {
				return mysqlRows("idx", []driver.Value{"ix_bad"}, []driver.Value{"ix_ts"}), nil
			}
			return row("ix_ts")
		case q == obIndexIDSQL:
			if f.fault == "ambiguous_index_id" {
				return row("ix_ts", int64(71), int64(2))
			}
			if f.fault == "multi_local_index" {
				return mysqlRows("idx,id,cnt", []driver.Value{"ix_bad", int64(70), int64(1)}, []driver.Value{"ix_ts", int64(71), int64(1)}), nil
			}
			return row("ix_ts", int64(71), int64(1))
		case q == obIndexColsSQL:
			if f.fault == "multi_local_index" {
				return mysqlRows("idx,seq,col,good",
					[]driver.Value{"ix_bad", 1, "tenant", true},
					[]driver.Value{"ix_ts", 1, "ts", true}), nil
			}
			return row("ix_ts", 1, "ts", true)
		case q == obPartitionsSQL:
			parts := [][]driver.Value{{"p0", "HASH", "id", nil}, {"p1", "HASH", "id", nil}}
			for i := len(parts); i < f.partitions; i++ {
				parts = append(parts, []driver.Value{fmt.Sprintf("p%d", i), "HASH", "id", nil})
			}
			return mysqlRows("part,method,expr,sub", parts...), nil
		case q == obTabletLocsSQL:
			tablet := int64(90)
			if f.fault == "tablet" && (len(f.calls) > 0 || f.proxy) {
				tablet++
			}
			locs := [][]driver.Value{{"p0", tablet, 1}, {"p1", 95, 1}}
			for i := len(locs); i < f.partitions; i++ {
				locs = append(locs, []driver.Value{fmt.Sprintf("p%d", i), int64(94 + i), 1})
			}
			if f.fault == "extra_tablet_part" {
				locs = append(locs, []driver.Value{"p_extra", int64(999), 1})
			}
			if f.fault == "dup_tablet_part" {
				locs = append(locs, []driver.Value{"p0", int64(91), 1})
			}
			if f.fault == "dup_tablet_part_close_err" {
				locs = append(locs, []driver.Value{"p0", int64(91), 1})
				return closeErrRows{Rows: mysqlRows("part,id,count", locs...), err: io.ErrUnexpectedEOF}, nil
			}
			return mysqlRows("part,id,count", locs...), nil
		case strings.HasPrefix(q, "EXPLAIN "):
			op := "|ID|OPERATOR|NAME|EST.ROWS|EST.TIME(us)|\n"
			n := 0
			if strings.Contains(q, "COUNT(*)") {
				op += "|0|SCALAR GROUP BY||1|1|\n"
				n++
			}
			op += fmt.Sprintf("|%d|LIMIT||1|1|\n", n)
			leaf := "events"
			if partitioned {
				leaf += "(ix_ts)"
			}
			op += fmt.Sprintf("|%d|TABLE RANGE SCAN|%s|2|1|\nOutputs & filters:\npartitions(p0), range_key([events.id]), is_index_back=false", n+1, leaf)
			if f.fault == "sort" {
				op = strings.ReplaceAll(op, "|LIMIT|", "|SORT|")
			}
			return mysqlRows("Query Plan", []driver.Value{op}), nil
		case strings.Contains(q, "COUNT(*) FROM (SELECT"):
			if f.fault == "count" {
				return nil, errors.New("private")
			}
			return row(1)
		case strings.HasSuffix(q, "LIMIT 0 FOR UPDATE"):
			pinned = true
			if f.fault == "metadata_route" && isolation == 0 || f.fault == "ignored_pin" {
				participant = true
			}
			if f.fault == "pin_rollback" {
				return nil, ErrIdentity
			}
			if f.onPin != nil {
				f.onPin()
			}
			if f.fault == "pin" {
				return nil, errors.New("private lock error")
			}
			return mysqlRows("id"), nil
		case strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)"):
			if f.emptyPartition != "" && strings.Contains(q, "PARTITION (`"+f.emptyPartition+"`)") {
				return mysqlRows("ts,id,tag"), nil
			}
			if strings.Contains(q, "PARTITION") != partitioned || !strings.Contains(q, "QUERY_TIMEOUT(") {
				f.t.Errorf("bad read %s", q)
			}
			if f.fault == "timeout" {
				return nil, context.DeadlineExceeded
			}
			key := int64(1)
			if len(args) > 3 {
				if partitioned {
					if !strings.Contains(q, "(`ts`,`id`,`tag`) > (?,?,?)") || args[4].Value != tag {
						f.t.Errorf("bad cursor %s %v", q, args)
					}
					key = int64(args[3].Value.(uint64)) + 1
				} else {
					key = int64(args[2].Value.(uint64)) + 1
				}
			}
			maxKey := f.maxKey
			if maxKey <= 0 {
				maxKey = 2
			}
			if key > maxKey {
				return mysqlRows("ts,id"), nil
			}
			if partitioned {
				return row("2026-01-01 00:00:00.123456", key, tag)
			}
			return row("2026-01-01 00:00:00.123456", key)
		case q == obStopSQL:
			switch f.fault {
			case "observer_null":
				return row(0, 1, nil)
			case "observer_duplicate":
				return row(0, 2, int64(0))
			}
			if f.fault == "observer_reused" {
				return row(0, 1, int64(101))
			}
			if f.fault == "residual" && args[1].Value == uint64(101) && args[3].Value == uint64(101) {
				return row(2, 1, int64(0))
			}
			if f.fault == "invisible" {
				return row(0, 0, int64(0))
			}
			if f.fault == "active" && args[0].Value == uint64(2) {
				return row(1, 1, int64(0))
			}
			return row(0, 1, int64(0))
		case q == "SHOW COUNT(*) WARNINGS":
			if f.fault == "observer_warning" || previous == obTxStateSQL && f.fault == "binding_warning" ||
				previous == obRouteSQL && pinned && (f.fault == "warning" || f.fault == "late_warning" && probes > 1) {
				return row(1)
			}
			return row(0)
		}
		f.t.Errorf("unexpected query %s", q)
		return nil, ErrCandidate
	}
	return newScriptConn(f.t, s)
}

func obTest(t *testing.T, partitioned bool) *obFixture {
	t.Helper()
	if partitioned {
		return obWriters(t, 2, false)
	}
	return obWriters(t, 1, false)
}

func obWriters(t *testing.T, n int, proxy bool) *obFixture {
	t.Helper()
	return obWritersWithTag(t, n, proxy, "")
}
func obWritersWithTag(t *testing.T, n int, proxy bool, tag string) *obFixture {
	t.Helper()
	return obPartitionFixture(t, n, n, proxy, tag)
}

func obPartitionFixture(t *testing.T, n, partitions int, proxy bool, tag string) *obFixture {
	t.Helper()
	partitioned := n > 1
	f := &obFixture{t: t, writers: n, partitions: partitions, proxy: proxy, tag: tag}
	ctx := context.Background()
	spec := Spec{Target: Target{Resource: "cluster", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events"}, TimeColumn: "ts", Strategy: OBPrimary, CutoffUTC: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC), Filters: []Filter{{Field: "tenant", Op: "=", ValueType: "integer", Values: []string{"5"}}}}
	if partitioned {
		spec.Strategy = OBPartition
	}
	p, err := f.engine.Plan(ctx, f.obConn(99, partitioned), spec, CountRequest{Cap: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if partitioned && (p.Count.State != "at_least" || p.Count.Rows != 2) {
		t.Fatalf("count %+v", p.Count)
	}
	f.req = OBRequest{Plan: p, Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}, Window: Window{Start: time.Now().UTC().Add(-time.Minute), End: time.Now().UTC().Add(time.Minute)}, Remaining: Limits{BatchSize: 1, RowsPerSec: 10000, Statement: 2 * time.Second, Receipt: time.Second}, NextNumber: 1}
	for i := 1; i <= n; i++ {
		c := f.obConn(int64(i), partitioned)
		w, err := f.engine.Acquire(ctx, c, p.Spec.Target, fmt.Sprint(i))
		if err != nil {
			t.Fatal(err)
		}
		f.conns = append(f.conns, c)
		f.req.Writers = append(f.req.Writers, w)
	}
	f.hooks = OBHooks{
		BeforeBatch: func(ctx context.Context, b Batch) error {
			f.calls = append(f.calls, b.Number)
			if f.fault == "prepare" {
				return errors.New("private")
			}
			return nil
		},
		BeforeStatement: func(ctx context.Context, b Batch) (StatementPermit, error) {
			if f.calls[len(f.calls)-1] != b.Number || b.Limit != 1 {
				t.Errorf("bad batch %d", b.Number)
			}
			return StatementPermit{Batch: b.ControlledBatch, Registered: f.fault != "registration", Authorized: f.fault != "lease"}, nil
		},
		AfterCommit: func(ctx context.Context, r Receipt) error {
			if OBReceiptDeferred(ctx) {
				if r.Number != 2 || len(r.Batch.Next.Key) != 0 || r.Batch.Next.Number != 0 || r.CommittedRows != 0 {
					t.Errorf("deferred receipt advanced %+v", r)
				}
			} else if (f.fault == "commit" || f.fault == "receipt") && r.Number == 2 {
				t.Error("missing deferred signal")
			}
			f.receipts = append(f.receipts, r)
			if f.fault == "receipt" && r.Number == 1 {
				return errors.New("private")
			}
			return nil
		},
	}
	return f
}

func (f *obFixture) obRun() (OBResult, error) {
	r, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		return OBResult{}, err
	}
	return r.Run(context.Background())
}

func TestOBGlobalBudgetAndResume(t *testing.T) {
	for _, partitioned := range []bool{false, true} {
		t.Run(fmt.Sprint(partitioned), func(t *testing.T) {
			f := obTest(t, partitioned)
			if partitioned {
				f.rendezvous = make(chan struct{})
			}
			rows := int64(len(f.conns))
			f.req.Remaining.Rows = &rows
			result, err := f.obRun()
			if err != nil || result.ConfirmedRows != rows || len(result.Cursors) != int(rows) || result.Reason != oak.ControlledBudgetReached || partitioned && f.peak.Load() != 2 {
				t.Fatalf("out=%+v err=%v", result, err)
			}
			f.req.Resume, f.req.Confirmed, f.req.NextNumber = result.Cursors, result.ConfirmedRows, result.NextNumber
			f.rendezvous = nil
			one := int64(1)
			f.req.Remaining.Rows = &one
			resumed, err := f.obRun()
			if err != nil || resumed.CommittedRows != rows+1 || resumed.Batches != 1 || int64(f.writes.Load()) != rows+1 || len(f.receipts) != int(rows+1) {
				t.Fatalf("resume %+v err=%v", resumed, err)
			}
			for i, r := range f.receipts {
				if r.Number != i+1 || r.CommittedRows != int64(i+1) || r.Batch.Next.Confirmed != r.CommittedRows {
					t.Fatal("receipt watermark")
				}
			}
			t.Logf("writers=%d peak=%d batchNumbers=%v rows=%d cursors=%d", len(f.conns), f.peak.Load(), f.calls, resumed.CommittedRows, len(resumed.Cursors))
		})
	}
}
func TestOBFailures(t *testing.T) {
	for _, fault := range []string{"pin", "prepare", "registration", "lease", "sort", "tenant", "table", "tablet", "trigger", "timeout", "write", "rollback", "commit", "receipt", "window", "partial", "cursor", "duplicate", "zero"} {
		t.Run(fault, func(t *testing.T) {
			f := obTest(t, true)
			f.fault = fault
			if fault != "duplicate" && fault != "commit" && fault != "receipt" {
				f.conns = f.conns[:1]
				f.req.Writers = f.req.Writers[:1]
			}
			switch fault {
			case "duplicate":
				f.req.Writers[1] = f.req.Writers[0]
			case "window":
				f.req.Window.End = time.Now().UTC().Add(-time.Second)
			case "partial":
				f.req.Plan.Spec.RequireFullBatch = true
				p, err := f.engine.Plan(context.Background(), f.conns[0], f.req.Plan.Spec, CountRequest{Cap: 1, Timeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				f.req.Plan = p
				f.req.Binding.ApprovedDigest = p.Digest
			case "cursor":
				f.req.Resume = map[string]Cursor{"p0": {Number: 1}}
			case "zero":
				var zero int64
				f.req.Remaining.Rows = &zero
			case "commit", "receipt":
				f.rendezvous = make(chan struct{})
			}
			out, err := f.obRun()
			if fault == "zero" {
				if err != nil || out.Reason != oak.ControlledBudgetReached || f.writes.Load() != 0 {
					t.Fatalf("%v %v", out, err)
				}
				return
			}
			if err == nil || strings.Contains(err.Error(), "private") {
				t.Fatalf("unsafe err %v %+v", err, out)
			}
			if want := map[string]string{"pin": "ob_batch_pin", "table": "ob_table_mismatch", "tablet": "ob_batch_drift", "trigger": "ob_batch_catalog"}[fault]; want != "" {
				if out.StructureStage != want || out.Phase != "structure" || out.Last == nil || out.Dispositions[out.Last.Number].Phase != "structure" || out.Frozen {
					t.Fatal(out.StructureStage, out.Phase)
				}
			}
			switch fault {
			case "commit", "receipt":
				if !out.Frozen || len(out.Pending) != 2 || len(out.Deferred) != 1 || out.Deferred[0].Number != 2 || out.Dispositions[2].Phase != "receipt_deferred" || f.writes.Load() != 2 || f.commits.Load() != 2 || out.ConfirmedRows != 0 || len(out.Cursors) != 0 {
					t.Fatalf("missing drain %+v", out)
				}
				if fault == "commit" && (out.Effect != Unknown || out.Reason != oak.ControlledUnknown || len(f.receipts) != 1) {
					t.Fatal("commit replay")
				}
				if fault == "receipt" && (out.Ack != Unconfirmed || out.CommittedRows != 2 || len(f.receipts) != 2) {
					t.Fatal("receipt replay")
				}
			case "rollback":
				if !out.Frozen || out.Effect != Unknown || f.writes.Load() != 1 {
					t.Fatal("rollback not frozen")
				}
			case "write", "partial":
				if out.Effect != RolledBack || out.Frozen || f.writes.Load() != 1 {
					t.Fatalf("unexpected rollback %+v", out)
				}
			default:
				if f.writes.Load() != 0 {
					t.Fatalf("%d unexpected writes", f.writes.Load())
				}
			}
			t.Logf("phase=%s writes=%d rows=%d frozen=%t pending=%d", out.Phase, f.writes.Load(), out.ConfirmedRows, out.Frozen, len(out.Pending))
		})
	}
}

func TestOBProofAndStop(t *testing.T) {
	f := obTest(t, true)
	prior := Prior{Binding: f.req.Binding, Writers: f.req.Writers}
	ctx := context.Background()
	observer := f.obConn(100, true)
	for _, tc := range []struct{ fault, state string }{{"", "stopped"}, {"active", "active"}, {"invisible", "inconclusive"},
		{"observer_null", "stopped"}, {"observer_duplicate", "inconclusive"}, {"observer_warning", "inconclusive"}} {
		f.fault = tc.fault
		p, err := f.engine.VerifyStopped(ctx, observer, prior)
		if p.State != tc.state || len(p.Evidence) != 2 || (err != nil) != (tc.state == "inconclusive") {
			t.Fatalf("%+v %v", p, err)
		}
	}
	f.fault = ""
	run, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	run.Stop()
	out, err := run.Run(ctx)
	if !errors.Is(err, context.Canceled) || out.Reason != oak.ControlledCanceled || f.writes.Load() != 0 || run.Wait(ctx) != nil {
		t.Fatalf("%+v %v", out, err)
	}
	if _, err = run.Run(ctx); !errors.Is(err, oak.ErrExecutorAlreadyRun) {
		t.Fatal(err)
	}
}

func TestOBCountAndPlanRefusal(t *testing.T) {
	f := obTest(t, true)
	for _, fault := range []string{"sort", "count", "tenant", "catalog"} {
		f.fault = fault
		p, err := f.engine.Plan(context.Background(), f.conns[0], f.req.Plan.Spec, CountRequest{Cap: 1, Timeout: time.Second})
		if err == nil || p.Digest != "" || fault == "count" && p.Count.State != "unavailable" {
			t.Fatalf("%s %+v %v", fault, p, err)
		}
	}
	if !slices.Equal(f.req.Plan.Partitions, []string{"p0", "p1"}) {
		t.Fatal("partitions")
	}
}

func TestOBResumedWaveFailure(t *testing.T) {
	f := obTest(t, true)
	rows := int64(2)
	f.req.Remaining.Rows = &rows
	first, err := f.obRun()
	if err != nil || first.ConfirmedRows != 2 {
		t.Fatal(err)
	}
	f.req.Resume, f.req.Confirmed, f.req.NextNumber = first.Cursors, first.ConfirmedRows, first.NextNumber
	f.hooks.AfterCommit = func(ctx context.Context, r Receipt) error {
		if r.Number == 3 {
			return ErrReceipt
		}
		if !OBReceiptDeferred(ctx) || r.CommittedRows != 2 || r.Batch.Next.Number != 0 {
			t.Error("advanced past gap")
		}
		return nil
	}
	out, err := f.obRun()
	if !errors.Is(err, ErrReceipt) || !out.Frozen || out.ConfirmedRows != 2 || out.CommittedRows != 4 || out.Cursors["p0"].Number != 1 || out.Cursors["p1"].Number != 2 || len(out.Deferred) != 1 {
		t.Fatalf("gap result %+v %v", out, err)
	}
	f.req.Resume, f.req.Confirmed, f.req.NextNumber = out.Cursors, out.ConfirmedRows, out.NextNumber
	if _, err = f.obRun(); !errors.Is(err, ErrCursor) || f.writes.Load() != 4 {
		t.Fatalf("frozen vector accepted: %v", err)
	}
}

func TestOBTimeKeyAndPlanLimits(t *testing.T) {
	f := obTest(t, true)
	p := f.req.Plan
	p.PK = []Column{p.Time, p.PK[0], p.PK[1]}
	stamp := time.Date(2026, 1, 1, 0, 0, 0, 123456000, time.UTC)
	c := Cursor{TimeUTC: stamp, Partition: "p0", Key: [][]byte{[]byte(pageTime(stamp)), []byte("18446744073709551615"), []byte("001")}}
	sql, args, err := obSelect(p, "p0", &c, 2)
	if err != nil || strings.Count(sql, "ORDER BY `ts`,`id`,`tag`") != 1 || args[3] != ^uint64(0) {
		t.Fatalf("%s %v %v", sql, args, err)
	}
	q, args, err := obDelete(p, "p0", []Cursor{c}, Window{Unlimited: true})
	if err != nil || !strings.Contains(q, "(`ts`,`id`,`tag`) IN ((?,?,?))") || args[2] != pageTime(stamp) || args[4] != "001" {
		t.Fatalf("%s %v %v", q, args, err)
	}
	c.Key[0] = []byte("bad")
	if _, err := obKeys(p, c); !errors.Is(err, ErrCursor) {
		t.Fatal("bad time key accepted")
	}
}

func TestOBWindowClosesInGuard(t *testing.T) {
	f := obTest(t, false)
	f.req.Window.End = time.Now().UTC().Add(80 * time.Millisecond)
	f.hooks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) {
		<-ctx.Done()
		return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
	}
	out, err := f.obRun()
	if err == nil || f.writes.Load() != 0 || out.ConfirmedRows != 0 {
		t.Fatalf("window result %+v %v", out, err)
	}
}

func TestOBExhaustedAndPartial(t *testing.T) {
	f := obTest(t, true)
	f.fault = "partial"
	out, err := f.obRun()
	if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 0 || len(out.Cursors) != 2 || len(f.receipts) != 4 || out.Batches != 4 {
		t.Fatalf("zero receipts %+v %v", out, err)
	}
}

func TestOBStructurePeerStop(t *testing.T) {
	f := obTest(t, true)
	ctx := context.Background()
	runner, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	r := runner.(*obRun)
	var out OBResult
	jobs, err := r.obWave(ctx, []string{"p0"}, &out)
	if err != nil || len(jobs) != 1 {
		t.Fatal(err)
	}
	var blocked atomic.Bool
	f.onPin = func() { blocked.Store(true) }
	jobs[0].effect = NoWrite // Set by obDispatch before opening the transaction.
	jobs[0].batch.Number = 1
	_, cancel, err := r.obAdmit(ctx, &jobs[0], &blocked)
	if cancel != nil {
		defer cancel()
	}
	if jobs[0].tx != nil {
		_ = jobs[0].tx.Rollback()
	}
	if !errors.Is(err, ErrBeforeStatement) || jobs[0].structureStage != "ob_batch_peer_stop" || jobs[0].phase != "structure" || f.writes.Load() != 0 {
		t.Fatal(err, jobs[0].structureStage)
	}
}

func TestOBStructurePeerBeforeCause(t *testing.T) {
	r := &obRun{}
	var out OBResult
	jobs := []obJob{
		{batch: Batch{ControlledBatch: oak.ControlledBatch{Number: 1}}, effect: NoWrite, phase: "structure", structureStage: "ob_batch_peer_stop", err: ErrBeforeStatement},
		{batch: Batch{ControlledBatch: oak.ControlledBatch{Number: 2}}, effect: NoWrite, phase: "structure", structureStage: "ob_batch_catalog", err: ErrStructure},
	}
	err := r.obSettle(context.Background(), jobs, &out)
	if !errors.Is(err, ErrBeforeStatement) || !errors.Is(err, ErrStructure) || out.Last.Number != 1 || out.Phase != "structure" || out.Frozen || out.Effect != NoWrite || len(out.Pending) != 2 || out.StructureStage != "ob_batch_catalog" || out.StructureBatch != 2 {
		t.Fatalf("last=%d detail=%s frozen=%t pending=%d", out.Last.Number, out.StructureStage, out.Frozen, len(out.Pending))
	}
}

func TestOBPeerCannotOverrideUnknownCommit(t *testing.T) {
	r := &obRun{}
	jobs := []obJob{
		{batch: Batch{ControlledBatch: oak.ControlledBatch{Number: 1}}, effect: NoWrite, phase: "structure", structureStage: "ob_batch_peer_stop", err: ErrBeforeStatement},
		{batch: Batch{ControlledBatch: oak.ControlledBatch{Number: 2}}, effect: NoWrite, phase: "structure", structureStage: "ob_batch_identity", err: ErrIdentity},
		{batch: Batch{ControlledBatch: oak.ControlledBatch{Number: 3}}, effect: Unknown, phase: "commit", err: ErrCommitUnknown},
	}
	var out OBResult
	err := r.obSettle(context.Background(), jobs, &out)
	if !errors.Is(err, ErrCommitUnknown) || out.Last.Number != 3 || out.Phase != "commit" || !out.Frozen || out.Effect != Unknown || out.StructureStage != "" || out.StructureBatch != 0 || len(out.Pending) != 3 {
		t.Fatal(out)
	}
}

func TestOBBlockedBeforeRegistration(t *testing.T) {
	f := obTest(t, true)
	var blocked atomic.Bool
	f.hooks.BeforeBatch = func(context.Context, Batch) error { blocked.Store(true); return nil }
	called := false
	f.hooks.BeforeStatement = func(context.Context, Batch) (StatementPermit, error) { called = true; return StatementPermit{}, nil }
	ctx := context.Background()
	r, e := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
	if e != nil {
		t.Fatal(e)
	}
	j := obJob{effect: NoWrite, phase: "prepare", batch: Batch{ControlledBatch: oak.ControlledBatch{Number: 2}}}
	_, cancel, err := r.(*obRun).obAdmit(ctx, &j, &blocked)
	if cancel != nil {
		defer cancel()
	}
	j.err = err
	if called || !errors.Is(j.err, ErrBeforeStatement) {
		t.Fatal("unexpected entry")
	}

	if j.phase != "prepare" {
		t.Error("not identifiable as pre-registration")
	}
}

func TestOBDeleteDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name, fault, kind string
		result            driver.Result
		execErr           error
		number            uint16
		freeze            bool
	}{
		{"server", "", "server", nil, fmt.Errorf("private wrapper: %w", &mysql.MySQLError{Number: 4012, Message: "private server"}), 4012, false},
		{"opaque", "", "execute", nil, errors.New("private error 4012"), 0, false},
		{"deadline", "", "deadline", nil, fmt.Errorf("private: %w", context.DeadlineExceeded), 0, false},
		{"canceled", "", "canceled", nil, context.Canceled, 0, false},
		{"rows", "", "rows_affected", driver.ResultNoRows, nil, 0, false},
		{"excess", "", "rows_affected", driver.RowsAffected(2), nil, 0, false},
		{"route", "commit_probe_error", "server", nil, &mysql.MySQLError{Number: 1213, Message: "private"}, 1213, true},
		{"rollback", "rollback", "server", nil, &mysql.MySQLError{Number: 1205, Message: "private"}, 1205, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := obWriters(t, 1, true)
			f.fault = tc.fault
			f.deleteResult = func(int64) (driver.Result, error) {
				time.Sleep(time.Millisecond)
				return tc.result, tc.execErr
			}
			out, err := f.obRun()
			d := out.Dispositions[1]
			var raw *mysql.MySQLError
			if !errors.Is(err, ErrWrite) || errors.As(err, &raw) || strings.Contains(err.Error(), "private") ||
				strings.Contains(fmt.Sprint(d), "private") || d.Delete.Kind != tc.kind || d.Delete.ErrorNumber != tc.number ||
				d.Delete.Elapsed < time.Millisecond || d.Delete.Before <= 0 || f.writes.Load() != 1 || f.commits.Load() != 0 ||
				len(out.Cursors) != 0 || len(f.receipts) != 0 || out.Frozen != tc.freeze || (d.Effect == Unknown) != tc.freeze ||
				!tc.freeze && d.Effect != RolledBack {
				t.Fatalf("err=%v disposition=%+v frozen=%v", err, d, out.Frozen)
			}
			if tc.name == "route" && (out.StructureStage != "ob_tx_commit_route" || out.StructureErrorNumber != 4012) {
				t.Fatalf("misattributed route failure: %q %d", out.StructureStage, out.StructureErrorNumber)
			}
		})
	}
}

func TestOBDeleteNumbersBoundToWriters(t *testing.T) {
	f := obWriters(t, 2, true)
	f.rendezvous = make(chan struct{})
	f.deleteResult = func(id int64) (driver.Result, error) {
		return nil, &mysql.MySQLError{Number: uint16(4000 + id), Message: "private"}
	}
	out, err := f.obRun()
	if !errors.Is(err, ErrWrite) || out.Frozen || strings.Contains(err.Error(), "private") || len(out.Dispositions) != 2 || f.deleteRollbacks.Load() != 2 {
		t.Fatalf("err=%v dispositions=%+v", err, out.Dispositions)
	}
	for _, b := range out.Pending {
		d := out.Dispositions[b.Number]
		if d.Effect != RolledBack || d.Delete.ErrorNumber != uint16(4000+b.Number) {
			t.Fatalf("batch=%d disposition=%+v", b.Number, d)
		}
	}
}

func TestOBPeerCrossPhase(t *testing.T) {
	for _, phase := range []string{"begin", "structure"} {
		for _, unknown := range []bool{false, true} {
			jobs := []obJob{
				{batch: Batch{ControlledBatch: oak.ControlledBatch{Number: 1}}, effect: NoWrite, phase: phase, peerStopped: true, err: ErrBeforeStatement},
				{batch: Batch{ControlledBatch: oak.ControlledBatch{Number: 2}}, effect: RolledBack, phase: "execute", err: ErrWrite},
			}
			if phase == "structure" {
				jobs[0].structureStage = "ob_batch_peer_stop"
			}
			if unknown {
				jobs = append(jobs, obJob{batch: Batch{ControlledBatch: oak.ControlledBatch{Number: 3}}, effect: Unknown, phase: "commit", err: ErrCommitUnknown})
			}
			var out OBResult
			err := (&obRun{}).obSettle(context.Background(), jobs, &out)
			if !errors.Is(err, ErrWrite) || !errors.Is(err, ErrBeforeStatement) || out.Frozen != unknown || len(out.Pending) != len(jobs) {
				t.Fatal(err, out)
			}
			if unknown {
				if !errors.Is(err, ErrCommitUnknown) || out.Last.Number != 3 || out.Phase != "commit" || out.Effect != Unknown || out.PeerFailureBatch != 0 || out.PeerFailureStage != "" {
					t.Fatal(out)
				}
			} else if out.Last.Number != 1 || out.Phase != phase || out.PeerFailureBatch != 2 || out.PeerFailureStage != "execute" {
				t.Fatal(out)
			}
		}
	}
}

func TestOBIdentityDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		fault, stage string
		code         uint16
	}{{"tenant_read", "ob_tenant_read", 4012}, {"autocommit", "ob_autocommit_mismatch", 0}, {"table", "ob_table_mismatch", 0}} {
		f := obTest(t, false)
		f.fault = tc.fault
		out, err := f.obRun()
		if !errors.Is(err, ErrIdentity) || strings.Contains(err.Error(), "private") || out.StructureStage != tc.stage || out.StructureErrorNumber != tc.code || out.StructureBatch != 1 || out.Frozen || f.writes.Load() != 0 {
			t.Fatal(tc, err, out)
		}
	}
}

func obProxyTest(t *testing.T) *obFixture { return obWriters(t, 2, true) }

func TestOBMetadataRoute(t *testing.T) {
	for _, n := range []int{1, 2, 8} {
		for _, mode := range []string{"metadata_route", "repeatable", "serial"} {
			t.Run(fmt.Sprintf("%d/%s", n, mode), func(t *testing.T) {
				f := obWriters(t, n, true)
				f.fault = mode
				out, err := f.obRun()
				want := int32(2 * len(f.conns))
				if err != nil || len(out.Cursors) != n || out.ConfirmedRows != int64(want) || out.CommittedRows != int64(want) || len(f.receipts) != int(want) || f.writes.Load() != want || f.commits.Load() != want || out.Frozen {
					t.Fatalf("stage=%s batch=%d rows=%d writes=%d err=%v", out.StructureStage, out.StructureBatch, out.CommittedRows, f.writes.Load(), err)
				}
			})
		}
	}
}

func TestOBProxyBindingRefusals(t *testing.T) {
	for _, fault := range []string{
		"unknown_isolation", "changed_isolation", "pending_transaction", "ignored_options", "lost_binding",
		"binding_error", "binding_missing", "binding_warning", "pin_backend_drift", "ignored_pin",
		"missing_tx", "ended_tx", "stale_tx", "tx_changed", "multiple_states",
		"marker_empty", "marker_duplicate", "marker_user", "marker_wildcard", "marker_malformed", "marker_flags",
	} {
		t.Run(fault, func(t *testing.T) {
			f := obWriters(t, 1, true)
			f.fault = fault
			guarded := false
			guard := f.hooks.BeforeStatement
			f.hooks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) { guarded = true; return guard(ctx, b) }
			out, err := f.obRun()
			stage := "ob_tx_binding"
			if fault == "pin_backend_drift" || fault == "ignored_pin" {
				stage = "ob_backend_mismatch"
			}
			if !errors.Is(err, ErrIdentity) || out.StructureStage != stage || out.StructureBatch != 1 || guarded != (fault == "lost_binding" || fault == "tx_changed") || out.Dispositions[1].BeforeGuard == guarded || out.Frozen || f.writes.Load() != 0 || f.commits.Load() != 0 || len(f.receipts) != 0 || strings.Contains(err.Error(), "private") {
				t.Fatalf("guarded=%t stage=%s err=%v", guarded, out.StructureStage, err)
			}
			if fault == "binding_error" && out.StructureErrorNumber != 4012 {
				t.Fatal("lost error number")
			}
		})
	}
}

func TestOBProxyPrecommitRefusals(t *testing.T) {
	for _, fault := range []string{"commit_drift", "commit_probe_error", "commit_drift_rollback", "commit_binding_lost", "commit_tx_changed", "commit_tx_changed_rollback", "commit_marker_error"} {
		t.Run(fault, func(t *testing.T) {
			f := obWriters(t, 1, true)
			f.fault = fault
			out, err := f.obRun()
			lost := fault == "commit_drift_rollback" || fault == "commit_tx_changed_rollback"
			if !errors.Is(err, ErrIdentity) || !errors.Is(err, ErrCommitUnknown) || out.StructureStage != "ob_tx_commit_route" || out.Effect != Unknown || !out.Frozen || out.Dispositions[1].Effect != Unknown || errors.Is(err, ErrRollback) != lost || f.writes.Load() != 1 || f.commits.Load() != 0 || len(f.receipts) != 0 || out.ConfirmedRows != 0 || len(out.Cursors) != 0 || strings.Contains(err.Error(), "private") {
				t.Fatalf("err=%v stage=%s effect=%v frozen=%t writes=%d", err, out.StructureStage, out.Effect, out.Frozen, f.writes.Load())
			}
		})
	}
}

func TestOBRouteSwitch(t *testing.T) {
	f := obProxyTest(t)
	guard := f.hooks.BeforeStatement
	f.hooks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) {
		if b.Writer.ConnectionID < 11 || b.Writer.OBRoute.Backend != b.Writer.ConnectionID {
			t.Error("unpinned registration")
		}
		return guard(ctx, b)
	}
	f.fault = "switch"
	run, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	out, err := run.Run(context.Background())
	if err != nil || f.writes.Load() == 0 {
		t.Fatal(out.StructureStage, err)
	}
}
func TestOBLegacyAbsence(t *testing.T) {
	f := obTest(t, true)
	for i := range f.req.Writers {
		f.req.Writers[i].OBRoute = OBRoute{}
	}
	p, err := f.engine.VerifyStopped(context.Background(), f.obConn(100, true), Prior{Binding: f.req.Binding, Writers: f.req.Writers})
	if err == nil || p.State == "stopped" {
		t.Fatal(p.State)
	}
}

func TestOBRouteFailures(t *testing.T) {
	ctx := context.Background()
	for _, fault := range []string{"late_timeout", "route_timeout", "backend_mismatch", "missing", "collision", "proxy_drift", "late_drift", "warning", "late_warning"} {
		t.Run(fault, func(t *testing.T) {
			f := obProxyTest(t)
			f.fault = fault
			guarded := false
			guard := f.hooks.BeforeStatement
			f.hooks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) { guarded = true; return guard(ctx, b) }
			runner, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			out, err := runner.Run(ctx)
			if (fault == "route_timeout" || fault == "late_timeout") && (out.StructureErrorNumber != 4012 || strings.Contains(err.Error(), "private")) {
				t.Fatalf("unsafe diagnostic %d %v", out.StructureErrorNumber, err)
			}
			want := map[string]string{"late_timeout": "ob_tx_route_read", "route_timeout": "ob_route_read", "backend_mismatch": "ob_backend_mismatch", "missing": "ob_proxy_changed", "collision": "ob_route_read", "proxy_drift": "ob_proxy_changed", "late_drift": "ob_tx_route_changed", "warning": "ob_route_read", "late_warning": "ob_tx_route_read"}
			if out.StructureStage != want[fault] {
				t.Errorf("stage %s want %s", out.StructureStage, want[fault])
			}
			if !errors.Is(err, ErrIdentity) || f.writes.Load() != 0 || guarded != (fault == "late_drift" || fault == "late_warning" || fault == "late_timeout") || out.Dispositions[1].BeforeGuard == guarded {
				t.Fatal(fault, err, guarded, out.Dispositions)
			}
		})
	}
	f := obProxyTest(t)
	f.conns[0] = f.obConn(1, true)
	if _, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks); !errors.Is(err, ErrIdentity) {
		t.Fatal("replacement connection accepted")
	}
	f = obProxyTest(t)
	f.req.Writers[1].OBRoute.Proxy = f.req.Writers[0].OBRoute.Proxy
	if _, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks); !errors.Is(err, ErrIdentity) {
		t.Fatal("duplicate proxy accepted")
	}
}
func TestOBProxyStopRequiresFence(t *testing.T) {
	f := obProxyTest(t)
	prior := Prior{Binding: f.req.Binding, Writers: f.req.Writers}
	observer := f.obConn(100, true)
	for _, fault := range []string{"residual", "invisible", "absent"} {
		f.fault = fault
		p, err := f.engine.VerifyStopped(context.Background(), observer, prior)
		if fault == "residual" {
			if err != nil || p.State != "active" {
				t.Fatal(p.State, err)
			}
		} else if !errors.Is(err, ErrStopProof) || p.State != "inconclusive" {
			t.Fatal(fault, p.State, err)
		}
	}
}

func TestOBStopObserverAndRoutePin(t *testing.T) {
	f := obTest(t, true)
	ctx := context.Background()
	f.fault = "observer_reused"
	p, err := f.engine.VerifyStopped(ctx, f.obConn(100, true), Prior{Binding: f.req.Binding, Writers: f.req.Writers})
	if !errors.Is(err, ErrStopProof) || p.State != "inconclusive" {
		t.Errorf("proxy observer proved %s", p.State)
	}
	f.fault = "outside"
	if _, err := ReadOBRoute(ctx, f.conns[0]); err != nil {
		t.Error("route warning probe unpinned")
	}
	f.fault = "pin_rollback"
	run, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	out, err := run.Run(ctx)
	if !errors.Is(err, ErrRollback) || !out.Frozen || f.writes.Load() != 0 {
		t.Errorf("rollback failure frozen=%t err=%v", out.Frozen, err)
	}
}

func TestOBProbeRollbackEvidence(t *testing.T) {
	for _, fault := range []string{"probe_rollback", "probe_both"} {
		f := obProxyTest(t)
		f.fault = fault
		route, err := ReadOBRoute(context.Background(), f.conns[0])
		if route != (OBRoute{}) || !errors.Is(err, ErrRollback) || !errors.Is(err, ErrIdentity) || strings.Contains(err.Error(), "private") {
			t.Errorf("%s route=%v err=%v", fault, route, err)
		}
		if _, err = f.engine.Acquire(context.Background(), f.conns[0], f.req.Plan.Spec.Target, "1"); !errors.Is(err, ErrRollback) {
			t.Errorf("acquire %v", err)
		}
		if _, err = f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks); !errors.Is(err, ErrRollback) {
			t.Errorf("new run %v", err)
		}
	}
}

func TestOBBackendStage(t *testing.T) {
	for _, fault := range []string{"switch", "duplicate_backend"} {
		f := obTest(t, true)
		want := "ob_backend_changed"
		if fault == "duplicate_backend" {
			f = obProxyTest(t)
			want = "ob_backend_duplicate"
		}
		f.fault = fault
		run, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := run.Run(context.Background())
		if !errors.Is(err, ErrIdentity) || out.StructureStage != want || f.writes.Load() > 1 {
			t.Fatal(fault, out.StructureStage, err)
		}
	}
}

func TestOBInitializationIdentityFailure(t *testing.T) {
	for _, fault := range []string{"init_proxy", "probe_rollback", "probe_both"} {
		f := obProxyTest(t)
		f.fault = fault
		runner, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
		stage, number, confirmed := f.engine.InitializationIdentityFailure(err)
		if runner != nil || err == nil || confirmed != (fault == "init_proxy") || confirmed && stage != "ob_proxy_changed" || fault == "probe_both" && number != 4012 || f.writes.Load() != 0 {
			t.Fatal(fault, stage, number, confirmed, err)
		}
	}
}

func TestOBAcquireIdentityDiagnostic(t *testing.T) {
	for _, tc := range []struct {
		fault, stage string
		number       uint16
		cause        error
	}{
		{"acquire_mismatch", "ob_backend_mismatch", 0, nil},
		{"probe_begin", "ob_route_read", 4012, nil},
		{"probe_deadline", "ob_route_read", 0, context.DeadlineExceeded},
		{"probe_cancel", "ob_route_read", 0, context.Canceled},
		{"probe_unknown", "ob_route_read", 0, ErrCommitUnknown},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			f := obProxyTest(t)
			f.fault = tc.fault
			_, err := f.engine.Acquire(context.Background(), f.conns[0], f.req.Plan.Spec.Target, "1")
			stage, n, confirmed := f.engine.InitializationIdentityFailure(err)
			if !errors.Is(err, ErrIdentity) || stage != tc.stage || n != tc.number || confirmed != (tc.cause == nil) || tc.cause != nil && !errors.Is(err, tc.cause) || strings.Contains(err.Error(), "private") || f.writes.Load() != 0 {
				t.Fatal(stage, n, confirmed, err)
			}
		})
	}
}

// Raise after database/sql has returned the driver error, so the
// synthetic driver does not strand database/sql's internal read lock.
type panicProbeError struct{}

func (panicProbeError) Error() string { return "private probe" }
func (panicProbeError) Is(error) bool { panic("private probe") }

func TestOBProxyDeleteFailureBoundary(t *testing.T) {
	if !(OBEngine{}).VerifiesProxyDeleteRoute() {
		t.Fatal("missing proxy guard")
	}
	for _, fault := range []string{"rollback", "deadline", "probe_panic"} {
		t.Run(fault, func(t *testing.T) {
			f := obWriters(t, 1, true)
			f.fault = fault
			var op context.Context
			before := f.hooks.BeforeStatement
			f.hooks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) {
				op = ctx
				return before(ctx, b)
			}
			if fault == "deadline" {
				f.req.Remaining.Statement = 250 * time.Millisecond
			}
			f.deleteResult = func(int64) (driver.Result, error) {
				if fault == "deadline" {
					<-op.Done()
				}
				return nil, errors.New("private DELETE failure")
			}
			out, err := f.obRun()
			if !errors.Is(err, ErrCommitUnknown) || !out.Frozen || out.Effect != Unknown || out.Dispositions[1].Effect != Unknown ||
				len(out.Pending) != 1 || len(out.Cursors) != 0 || len(f.receipts) != 0 || f.writes.Load() != 1 || f.commits.Load() != 0 || strings.Contains(err.Error(), "private") {
				t.Fatalf("unsafe disposition %v frozen=%t stage=%s", err, out.Frozen, out.StructureStage)
			}
			switch fault {
			case "rollback":
				if !errors.Is(err, ErrRollback) || !errors.Is(err, ErrWrite) || errors.Is(err, ErrIdentity) || out.StructureStage != "" || f.deleteRollbacks.Load() != 1 {
					t.Fatalf("rollback failure: %v", err)
				}
			case "deadline":
				if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrWrite) || out.StructureStage != "ob_tx_commit_route" {
					t.Fatalf("lost deadline: %v", err)
				}
			case "probe_panic":
				until := time.Now().Add(time.Second)
				for f.deleteRollbacks.Load() == 0 && time.Now().Before(until) {
					time.Sleep(time.Millisecond)
				}
				if f.deleteRollbacks.Load() != 1 || out.StructureStage != "ob_tx_commit_route" {
					t.Fatal("lost cancellation or route stage")
				}
			}
		})
	}
}

func TestOBProxyDeleteFailureRoute(t *testing.T) {
	for _, tc := range []struct {
		fault  string
		result driver.Result
		cause  error
		freeze bool
	}{
		{"stable", nil, ErrWrite, false},
		{"commit_drift", nil, ErrWrite, true},
		{"commit_tx_changed", nil, ErrWrite, true},
		{"commit_binding_lost", nil, ErrWrite, true},
		{"commit_probe_error", nil, ErrWrite, true},
		{"commit_marker_error", nil, ErrWrite, true},
		{"commit_drift_rollback", nil, ErrWrite, true},
		{"commit_drift", driver.RowsAffected(2), ErrWrite, true},
		{"commit_drift", driver.ResultNoRows, ErrWrite, true},
		{"commit_drift", driver.RowsAffected(0), ErrPartialBatch, true},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			f := obWriters(t, 1, true)
			if tc.cause == ErrPartialBatch {
				spec := f.req.Plan.Spec
				spec.RequireFullBatch = true
				plan, err := f.engine.Plan(context.Background(), f.conns[0], spec, CountRequest{Cap: 1, Timeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				f.req.Plan = plan
				f.req.Binding.ApprovedDigest = plan.Digest
			}
			f.fault = tc.fault
			f.deleteResult = func(int64) (driver.Result, error) {
				if tc.result == nil {
					return nil, errors.New("private server detail")
				}
				return tc.result, nil
			}
			out, err := f.obRun()
			if tc.cause == ErrPartialBatch && out.Dispositions[1].Delete.Kind != "partial_batch" {
				t.Fatal("missing partial batch evidence")
			}
			if !errors.Is(err, tc.cause) || strings.Contains(err.Error(), "private") || f.writes.Load() != 1 || f.commits.Load() != 0 || len(f.receipts) != 0 || len(out.Cursors) != 0 || len(out.Pending) != 1 || f.deleteRollbacks.Load() != 1 {
				t.Fatalf("unsafe failure: err=%v pending=%d rollback=%d", err, len(out.Pending), f.deleteRollbacks.Load())
			}
			want := RolledBack
			if tc.freeze {
				want = Unknown
			}
			if out.Effect != want || out.Dispositions[1].Effect != want || out.Frozen != tc.freeze || errors.Is(err, ErrIdentity) != tc.freeze || errors.Is(err, ErrCommitUnknown) != tc.freeze || (out.StructureStage == "ob_tx_commit_route") != tc.freeze || errors.Is(err, ErrRollback) != (tc.fault == "commit_drift_rollback") {
				t.Fatalf("err=%v stage=%s effect=%s frozen=%t", err, out.StructureStage, out.Effect, out.Frozen)
			}
		})
	}
}

func TestOBProxyCompoundDeleteFailures(t *testing.T) {
	for _, tc := range []struct {
		name           string
		drift, success int64
		confirmed      int64
		deferred       int
	}{
		{"earlier_write", 2, 0, 0, 0},
		{"later_write", 1, 0, 0, 0},
		{"committed_before_gap", 2, 1, 1, 0},
		{"committed_after_gap", 1, 2, 0, 1},
		{"commit_then_write_then_drift", 3, 1, 1, 0},
		{"write_then_commit_then_drift", 3, 2, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writers := max(2, int(tc.drift))
			f := obWriters(t, writers, true)
			f.driftWriter = tc.drift
			f.rendezvous = make(chan struct{})
			f.deleteResult = func(id int64) (driver.Result, error) {
				if id == tc.success {
					return driver.RowsAffected(1), nil
				}
				return nil, errors.New("private delete error")
			}
			out, err := f.obRun()
			d := out.Dispositions[int(tc.drift)]
			if !out.Frozen || d.Effect != Unknown || d.Phase != "execute" || !errors.Is(err, ErrIdentity) || !errors.Is(err, ErrWrite) || !errors.Is(err, ErrCommitUnknown) ||
				int(f.peak.Load()) != writers || int(f.writes.Load()) != writers || int(f.commits.Load()) != int(tc.confirmed)+tc.deferred || int(f.deleteRollbacks.Load()+f.commits.Load()) != writers ||
				out.ConfirmedRows != tc.confirmed || len(out.Cursors) != int(tc.confirmed) || len(out.Pending) != writers-int(tc.confirmed) || len(out.Deferred) != tc.deferred || len(f.receipts) != int(f.commits.Load()) {
				t.Fatalf("err=%v frozen=%t disposition=%+v confirmed=%d deferred=%d", err, out.Frozen, d, out.ConfirmedRows, len(out.Deferred))
			}
		})
	}
}

type panicAffectedRows struct{}

func (panicAffectedRows) LastInsertId() (int64, error) { return 0, nil }

func (panicAffectedRows) RowsAffected() (int64, error) { panic("private affected row panic") }

// database/sql can retain its connection lock when a driver panics.
// Use a bounded child process per fault so even a poisoned connection
// cannot strand cleanup goroutines or hang the rest of the test suite.
func TestOBProxyDriverPanic(t *testing.T) {
	const onlyThisTest = "-test.run=^TestOBProxyDriverPanic$"
	if len(os.Args) == 4 && os.Args[1] == onlyThisTest && os.Args[2] == "--" {
		fault := os.Args[3]
		f := obWriters(t, 1, true)
		f.fault = fault
		f.deleteResult = func(int64) (driver.Result, error) {
			switch fault {
			case "panic_rows":
				return panicAffectedRows{}, nil
			case "panic_commit":
				return driver.RowsAffected(1), nil
			case "panic_exec":
				panic("private exec panic")
			}
			return nil, errors.New("private DELETE")
		}
		if fault == "panic_bound_init" {
			runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
			_, _, _, _, confirmed := f.engine.InitializationRejection(err)
			if runner != nil || confirmed || !errors.Is(err, ErrRollback) || f.writes.Load() != 0 || strings.Contains(err.Error(), "private") || t.Failed() {
				os.Exit(1)
			}
			fmt.Println("panic result frozen")
			os.Exit(0)
		}
		out, err := f.obRun()
		stage, phase, commits := "", "execute", int32(0)
		before := fault == "panic_admit" || fault == "panic_prewrite" || fault == "panic_admit_rollback"
		if fault == "panic_query" || fault == "panic_route_rollback" {
			stage = "ob_tx_commit_route"
		}
		if fault == "panic_commit" {
			phase, commits = "commit", 1
		}
		writes := int32(1)
		if before {
			writes, phase = 0, "structure"
		}
		if fault == "panic_route_init" {
			if !errors.Is(err, ErrRollback) || f.writes.Load() != 0 || f.commits.Load() != 0 || len(f.receipts) > 0 || strings.Contains(err.Error(), "private") || t.Failed() {
				os.Exit(1)
			}
		} else if !errors.Is(err, ErrCommitUnknown) || strings.Contains(err.Error(), "private") || !out.Frozen || out.Effect != Unknown ||
			out.Dispositions[1].Effect != Unknown || out.Phase != phase || !before && out.StructureStage != stage ||
			len(out.Pending) != 1 || len(out.Cursors) != 0 || len(f.receipts) != 0 || f.writes.Load() != writes || f.commits.Load() != commits ||
			before && (!errors.Is(err, ErrRollback) || out.Dispositions[1].BeforeGuard != (fault != "panic_prewrite")) ||
			fault == "panic_route_rollback" && (!errors.Is(err, ErrWrite) || !errors.Is(err, ErrIdentity) || out.StructureErrorNumber != 4016) ||
			(fault == "panic_rollback" || fault == "panic_route_rollback") && (f.deleteRollbacks.Load() != 1 || !errors.Is(err, ErrRollback)) || t.Failed() {
			fmt.Fprintf(os.Stderr, "unsafe driver panic disposition: frozen=%t effect=%s stage=%s", out.Frozen, out.Effect, out.StructureStage)
			os.Exit(1)
		}
		// Do not call Close on the corrupted in-memory driver.
		fmt.Println("panic result frozen")
		os.Exit(0)
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, fault := range []string{"panic_admit", "panic_prewrite", "panic_admit_rollback", "panic_route_init", "panic_bound_init", "panic_exec", "panic_rows", "panic_query", "panic_rollback", "panic_route_rollback", "panic_commit"} {
		t.Run(fault, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			child := exec.CommandContext(ctx, bin, onlyThisTest, "--", fault)
			if output, err := child.CombinedOutput(); err != nil || !strings.Contains(string(output), "panic result frozen") {
				t.Fatalf("driver panic not contained: %v %v %s", err, ctx.Err(), output)
			}
		})
	}
}

func TestOBProxyConcurrentUnknownDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		fault  string
		number uint16
	}{{"commit", 0}, {"commit_and_probe", 4016}} {
		t.Run(tc.fault, func(t *testing.T) {
			f := obWriters(t, 2, true)
			f.fault = tc.fault
			f.rendezvous = make(chan struct{})
			f.driftWriter = 2
			out, err := f.obRun()
			if !errors.Is(err, ErrCommitUnknown) || !errors.Is(err, ErrIdentity) || f.commits.Load() != 1 || f.deleteRollbacks.Load() != 1 || !out.Frozen || out.Last == nil || out.Last.Number != 1 || out.Phase != "commit" ||
				out.StructureStage != "ob_tx_commit_route" || out.PeerFailureStage != out.StructureStage || out.PeerFailureBatch != 2 || out.StructureBatch != 2 || out.StructureErrorNumber != tc.number || strings.Contains(err.Error(), "private") ||
				out.Dispositions[1].Effect != Unknown || out.Dispositions[2].Effect != Unknown || len(f.receipts) != 0 {
				t.Fatalf("lost peer or changed primary: %v stage=%s batch=%d", err, out.StructureStage, out.StructureBatch)
			}
		})
	}
}

func TestOBPeerStopBeforeWriteAndAmbiguousRoute(t *testing.T) {
	// Model settlement in dispatch order, independent of goroutine timing.
	jobs := []obJob{
		{peerStopped: true, effect: NoWrite, phase: "structure", structureStage: "ob_batch_peer_stop", err: ErrBeforeStatement},
		{effect: RolledBack, phase: "execute", err: ErrWrite},
		{effect: Unknown, phase: "execute", structureStage: "ob_tx_commit_route", err: errors.Join(ErrWrite, ErrIdentity, ErrCommitUnknown)},
	}
	for i := range jobs {
		jobs[i].batch.Number = i + 1
	}
	var out OBResult
	err := new(obRun).obSettle(context.Background(), jobs, &out)
	if !errors.Is(err, ErrBeforeStatement) || !errors.Is(err, ErrWrite) || !errors.Is(err, ErrIdentity) || !errors.Is(err, ErrCommitUnknown) ||
		!out.Frozen || out.Effect != Unknown || out.StructureStage != "ob_tx_commit_route" || out.StructureBatch != 3 || len(out.Pending) != 3 ||
		out.Dispositions[1].Effect != NoWrite || out.Dispositions[2].Effect != RolledBack || out.Dispositions[3].Effect != Unknown {
		t.Fatalf("wave not frozen: %+v %v", out, err)
	}
}

func TestOBLongCompositeKeyResume(t *testing.T) {
	tag := strings.Repeat("🪄", 200)
	f := obWritersWithTag(t, 2, true, tag)
	one := int64(1)
	f.req.Remaining.Rows = &one
	first, err := f.obRun()
	if err != nil || first.ConfirmedRows != 1 || len(first.Cursors) != 1 {
		t.Fatalf("first %v %d", err, first.ConfirmedRows)
	}
	for _, c := range first.Cursors {
		if len(c.Key) != 2 || string(c.Key[1]) != tag {
			t.Fatal("lost key")
		}
		for _, invalid := range []string{tag + "x", strings.Repeat("x", 201), string([]byte{0xff})} {
			bad := copyCursor(c)
			bad.Key[1] = []byte(invalid)
			if _, e := obKeys(f.req.Plan, bad); e == nil {
				t.Fatal("accepted invalid cursor")
			}
			if _, _, e := obDelete(f.req.Plan, c.Partition, []Cursor{bad}, f.req.Window); e == nil {
				t.Fatal("accepted invalid delete")
			}
		}
	}
	f.req.Resume, f.req.Confirmed, f.req.NextNumber = first.Cursors, first.ConfirmedRows, first.NextNumber
	three := int64(3)
	f.req.Remaining.Rows = &three
	next, err := f.obRun()
	if err != nil || next.ConfirmedRows != 4 || f.writes.Load() != 4 {
		t.Fatalf("resume %v %d", err, next.ConfirmedRows)
	}
}

func TestOBPartitionKeyLimits(t *testing.T) {
	c := planColumn{Column: Column{SQLType: "varchar(256)", Collation: "utf8mb4_bin", MaxBytes: 1024}, Nullable: "NO"}
	if !obPlanPK(OBPartition, c) || planPK(c) || obPlanPK(OBPrimary, c) {
		t.Fatal("text key limit leaked")
	}
	c.MaxBytes++
	if obPlanPK(OBPartition, c) {
		t.Fatal("oversized")
	}
	c.MaxBytes = 800
	c.Collation = "latin1_bin"
	if obPlanPK(OBPartition, c) {
		t.Fatal("unsupported charset")
	}
	c.SQLType = "varbinary(800)"
	if obPlanPK(OBPartition, c) {
		t.Fatal("binary limit changed")
	}
}

func TestOBProxySessIDNullAndUint64(t *testing.T) {
	ctx := context.Background()
	const highProxy uint64 = 12398972737178239002 // > math.MaxInt64 (real OBProxy 4.3.3.0-5 value)

	t.Run("scanner", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			src  any
			want uint64
		}{
			{"nil", nil, 0},
			{"uint64_high", highProxy, highProxy},
			{"int64_pos", int64(42), 42},
			{"bytes_high", []byte("12398972737178239002"), highProxy},
			{"string_max", "18446744073709551615", ^uint64(0)},
		} {
			n := obNullUint64(99)
			if err := n.Scan(tc.src); err != nil || uint64(n) != tc.want {
				t.Fatalf("%s: got (%d, %v), want (%d, nil)", tc.name, n, err, tc.want)
			}
		}
		for _, bad := range []any{int64(-1), "bad", []byte("bad"), "", "+1", " 1", "18446744073709551616", float64(1.5)} {
			var n obNullUint64
			if err := n.Scan(bad); err == nil {
				t.Fatalf("expected error for %#v, got %d", bad, n)
			}
		}
	})

	t.Run("json_unmarshal_still_requires_proxy", func(t *testing.T) {
		for _, raw := range []string{`{"backend":1}`, `{"backend":1,"proxy":null}`} {
			var r OBRoute
			if err := json.Unmarshal([]byte(raw), &r); !errors.Is(err, ErrIdentity) {
				t.Fatalf("%s: err = %v, want ErrIdentity", raw, err)
			}
		}
	})

	t.Run("read_route_null_and_high_uint64", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			count     int64
			proxy     any
			wantProxy uint64
			wantErr   error
		}{
			{"direct_null_count1", 1, nil, 0, nil},
			{"direct_null_count0_rejected", 0, nil, 0, ErrIdentity},
			{"proxy_uint64_high", 1, highProxy, highProxy, nil},
			{"proxy_bytes_high", 1, []byte("12398972737178239002"), highProxy, nil},
			{"corrupt_string", 1, "bad", 0, ErrIdentity},
			{"negative_int64", 1, int64(-1), 0, ErrIdentity},
		} {
			conn := newScriptConn(t, &mysqlScript{query: func(q string, _ []driver.NamedValue) (driver.Rows, error) {
				switch q {
				case obRouteSQL:
					return mysqlRows("id,cnt,proxy", []driver.Value{uint64(77), tc.count, tc.proxy}), nil
				case "SHOW COUNT(*) WARNINGS":
					return mysqlRows("w", []driver.Value{int64(0)}), nil
				default:
					return nil, errors.New("unexpected query: " + q)
				}
			}})
			got, err := ReadOBRoute(ctx, conn)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.wantErr)
				}
				continue
			}
			if err != nil || got.Backend != 77 || got.Proxy != tc.wantProxy {
				t.Fatalf("%s: got (%+v, %v), want (backend=77 proxy=%d)", tc.name, got, err, tc.wantProxy)
			}
		}
	})

	t.Run("acquire_direct_null_and_verify_stopped", func(t *testing.T) {
		f := obTest(t, false)
		target := f.req.Plan.Spec.Target
		directConn := func(id uint64, proxy any) *sql.Conn {
			return newScriptConn(t, &mysqlScript{query: func(q string, _ []driver.NamedValue) (driver.Rows, error) {
				switch q {
				case "SHOW VARIABLES LIKE 'ob_compatibility_mode'":
					return mysqlRows("k,v", []driver.Value{"ob_compatibility_mode", "MYSQL"}), nil
				case obIdentitySQL:
					return mysqlRows("v,t,u,db,id,fk,mode", []driver.Value{"5.7.25-OceanBase_CE-v4.3.5.2", int64(1002), "cleaner@%", "app", id, int64(1), "STRICT_ALL_TABLES"}), nil
				case obLimitsSQL:
					return mysqlRows("tz,q,trx,idle,lock,ac", []driver.Value{"+00:00", int64(3000000), int64(3000000), int64(3000000), int64(1000000), int64(1)}), nil
				case obTenantSQL:
					return mysqlRows("c", []driver.Value{int64(1)}), nil
				case obTableIDSQL:
					return mysqlRows("id", []driver.Value{int64(500001)}), nil
				case obRouteSQL:
					return mysqlRows("id,cnt,proxy", []driver.Value{id, int64(1), proxy}), nil
				case "SHOW COUNT(*) WARNINGS":
					return mysqlRows("w", []driver.Value{int64(0)}), nil
				default:
					return nil, errors.New("unexpected query: " + q)
				}
			}})
		}
		target.TableID = "500001"
		target.AccountDigest = ""
		wDirect, err := f.engine.Acquire(ctx, directConn(77, nil), target, "direct-w1")
		if err != nil || wDirect.OBRoute.Backend != 77 || wDirect.OBRoute.Proxy != 0 {
			t.Fatalf("Acquire direct NULL failed: session=%+v err=%v", wDirect, err)
		}
		wProxy := wDirect
		wProxy.Worker = "proxy-w1"
		wProxy.ConnectionID = 88
		wProxy.OBRoute = OBRoute{Backend: 88, Proxy: highProxy}

		observer := func(seen int64, obsProxy any) *sql.Conn {
			return newScriptConn(t, &mysqlScript{query: func(q string, _ []driver.NamedValue) (driver.Rows, error) {
				switch q {
				case "SHOW VARIABLES LIKE 'ob_compatibility_mode'":
					return mysqlRows("k,v", []driver.Value{"ob_compatibility_mode", "MYSQL"}), nil
				case obIdentitySQL:
					return mysqlRows("v,t,u,db,id,fk,mode", []driver.Value{"5.7.25-OceanBase_CE-v4.3.5.2", int64(1002), "cleaner@%", "app", uint64(200), int64(1), "STRICT_ALL_TABLES"}), nil
				case obLimitsSQL:
					return mysqlRows("tz,q,trx,idle,lock,ac", []driver.Value{"+00:00", int64(3000000), int64(3000000), int64(3000000), int64(1000000), int64(1)}), nil
				case obTenantSQL:
					return mysqlRows("c", []driver.Value{int64(1)}), nil
				case obTableIDSQL:
					return mysqlRows("id", []driver.Value{int64(500001)}), nil
				case obStopSQL:
					return mysqlRows("seen,self,proxy", []driver.Value{seen, int64(1), obsProxy}), nil
				case "SHOW COUNT(*) WARNINGS":
					return mysqlRows("w", []driver.Value{int64(0)}), nil
				default:
					return nil, errors.New("unexpected query: " + q)
				}
			}})
		}

		for _, tc := range []struct {
			name      string
			writer    Session
			seen      int64
			obsProxy  any
			wantState string
			wantErr   error
		}{
			{"direct_observer_null_sees_active_proxy", wProxy, 1, nil, "active", nil},
			{"direct_observer_null_absent_proxy_inconclusive", wProxy, 0, nil, "inconclusive", ErrStopProof},
			{"direct_observer_null_absent_direct_stopped", wDirect, 0, nil, "stopped", nil},
			{"corrupt_observer_proxy_string", wDirect, 0, "bad", "inconclusive", ErrStopProof},
			{"corrupt_observer_proxy_negative", wDirect, 0, int64(-1), "inconclusive", ErrStopProof},
		} {
			t.Run(tc.name, func(t *testing.T) {
				proof, err := f.engine.VerifyStopped(ctx, observer(tc.seen, tc.obsProxy), Prior{Binding: f.req.Binding, Writers: []Session{tc.writer}})
				if proof.State != tc.wantState || !errors.Is(err, tc.wantErr) || (tc.wantErr == nil && err != nil) {
					t.Fatalf("%s: got (state=%q, err=%v), want (state=%q, err=%v)", tc.name, proof.State, err, tc.wantState, tc.wantErr)
				}
			})
		}
	})
}
