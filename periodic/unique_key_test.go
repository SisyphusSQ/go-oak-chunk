package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestSpecKeyIndexValidationAndStrategyRejections(t *testing.T) {
	baseTarget := Target{Resource: "res", ServerUUID: "uuid", Schema: "app", Table: "events"}
	cutoff := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

	// Invalid identifier rejected across strategies.
	badSpec := Spec{Target: baseTarget, Strategy: MySQLTime, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: "uk;drop"}
	if err := validateSpecFor(badSpec, MySQLTime); !errors.Is(err, ErrPlan) {
		t.Fatalf("bad key index err = %v, want ErrPlan", err)
	}

	// MySQLPrimary, OBPrimary, and OBTime must reject non-PRIMARY KeyIndex.
	for _, st := range []Strategy{MySQLPrimary, OBPrimary, OBTime} {
		s := Spec{Target: baseTarget, Strategy: st, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: "uk_biz"}
		if err := validateSpecFor(s, st); !errors.Is(err, ErrPlan) {
			t.Fatalf("strategy %s with KeyIndex err = %v, want ErrPlan", st, err)
		}
	}

	// TiDBTuple must reject KeyIndex.
	tidbSpec := Spec{Target: baseTarget, Strategy: TiDBTuple, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: "uk_biz"}
	if tidbValidSpec(tidbSpec) {
		t.Fatalf("tidbValidSpec accepted KeyIndex")
	}

	// MySQLTime and OBPartition accept valid KeyIndex.
	for _, st := range []Strategy{MySQLTime, OBPartition} {
		s := Spec{Target: baseTarget, Strategy: st, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: "uk_biz"}
		if err := validateSpecFor(s, st); err != nil {
			t.Fatalf("strategy %s with valid KeyIndex err = %v, want nil", st, err)
		}
	}
}

func TestMySQLUniqueKeyRejectionsAndDigestCompatibility(t *testing.T) {
	ctx := context.Background()
	accountDigest := fmt.Sprintf("%x", sha256.Sum256([]byte("test@%")))
	target := Target{Resource: "res", ServerUUID: "11111111-1111-1111-1111-111111111111", Schema: "app", Table: "events", TableID: "42", AccountDigest: accountDigest}
	cutoff := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

	// 1. Zero digest regression: KeyIndex="" vs KeyIndex="PRIMARY" on PK table.
	pkScript := func() *sql.Conn {
		s := &mysqlScript{query: func(q string, args []driver.NamedValue) (driver.Rows, error) {
			switch {
			case strings.HasPrefix(q, "SELECT VERSION()"):
				return mysqlRows("v,u,fk", []driver.Value{"8.0.32", "test@%", int64(1)}), nil
			case strings.HasPrefix(q, "SELECT @@global.partial_revokes"):
				return mysqlRows("p", []driver.Value{int64(0)}), nil
			case q == planSafetyQuery:
				return mysqlRows("g,a,tr,un", []driver.Value{int64(1), int64(1), int64(0), int64(0)}), nil
			case strings.HasPrefix(q, planColumnsQuery):
				return mysqlRows("kind,eng,name,typ,coll,bytes,prec,null,extra",
					[]driver.Value{"BASE TABLE", "InnoDB", "id", "bigint unsigned", "", int64(0), nil, "NO", ""},
					[]driver.Value{"BASE TABLE", "InnoDB", "created_at", "datetime", "", int64(0), int64(0), "NO", ""},
				), nil
			case q == planIndexesQuery:
				return mysqlRows("name,seq,col,kind,sub,dir,vis",
					[]driver.Value{"PRIMARY", int64(1), "id", "BTREE", nil, "A", "YES"},
					[]driver.Value{"idx_created", int64(1), "created_at", "BTREE", nil, "A", "YES"},
				), nil
			default:
				return nil, errors.New("unexpected query: " + q)
			}
		}}
		return newScriptConn(t, s)
	}

	specEmpty := Spec{Target: target, Strategy: MySQLTime, TimeColumn: "created_at", CutoffUTC: cutoff}
	specPrimary := specEmpty
	specPrimary.KeyIndex = "PRIMARY"
	pEmpty, err := inspectPlan(ctx, pkScript(), specEmpty)
	if err != nil {
		t.Fatalf("inspectPlan empty KeyIndex failed: %v", err)
	}
	pPrimary, err := inspectPlan(ctx, pkScript(), specPrimary)
	if err != nil {
		t.Fatalf("inspectPlan PRIMARY KeyIndex failed: %v", err)
	}
	if pEmpty.Shape != pPrimary.Shape || pEmpty.Digest != pPrimary.Digest || pPrimary.Spec.KeyIndex != "" {
		t.Fatalf("PRIMARY normalization changed digest: empty=(%s,%s) primary=(%s,%s) keyIndex=%q",
			pEmpty.Shape, pEmpty.Digest, pPrimary.Shape, pPrimary.Digest, pPrimary.Spec.KeyIndex)
	}

	// 2. Rejections on UK tables.
	cases := []struct {
		name     string
		idxRows  [][]driver.Value
		colRows  [][]driver.Value
		wantErr  error
	}{
		{
			name: "missing_uk",
			idxRows: [][]driver.Value{
				{"idx_created", int64(1), "created_at", "BTREE", nil, "A", int64(1), "YES"},
			},
			wantErr: ErrStructure,
		},
		{
			name: "non_unique_index",
			idxRows: [][]driver.Value{
				{"uk_biz", int64(1), "biz_id", "BTREE", nil, "A", int64(1), "YES"},
				{"idx_created", int64(1), "created_at", "BTREE", nil, "A", int64(1), "YES"},
			},
			wantErr: ErrStructure,
		},
		{
			name: "prefix_uk",
			idxRows: [][]driver.Value{
				{"uk_biz", int64(1), "biz_code", "BTREE", int64(16), "A", int64(0), "YES"},
				{"idx_created", int64(1), "created_at", "BTREE", nil, "A", int64(1), "YES"},
			},
			wantErr: ErrStructure,
		},
		{
			name: "invisible_uk",
			idxRows: [][]driver.Value{
				{"uk_biz", int64(1), "biz_id", "BTREE", nil, "A", int64(0), "NO"},
				{"idx_created", int64(1), "created_at", "BTREE", nil, "A", int64(1), "YES"},
			},
			wantErr: ErrStructure,
		},
		{
			name: "descending_uk",
			idxRows: [][]driver.Value{
				{"uk_biz", int64(1), "biz_id", "BTREE", nil, "D", int64(0), "YES"},
				{"idx_created", int64(1), "created_at", "BTREE", nil, "A", int64(1), "YES"},
			},
			wantErr: ErrStructure,
		},
		{
			name: "nullable_uk_column",
			idxRows: [][]driver.Value{
				{"uk_biz", int64(1), "biz_id", "BTREE", nil, "A", int64(0), "YES"},
				{"idx_created", int64(1), "created_at", "BTREE", nil, "A", int64(1), "YES"},
			},
			colRows: [][]driver.Value{
				{"BASE TABLE", "InnoDB", "biz_id", "bigint unsigned", "", int64(0), nil, "YES", ""},
				{"BASE TABLE", "InnoDB", "created_at", "datetime", "", int64(0), int64(0), "NO", ""},
			},
			wantErr: ErrStructure,
		},
		{
			name: "generated_uk_column",
			idxRows: [][]driver.Value{
				{"uk_biz", int64(1), "biz_id", "BTREE", nil, "A", int64(0), "YES"},
				{"idx_created", int64(1), "created_at", "BTREE", nil, "A", int64(1), "YES"},
			},
			colRows: [][]driver.Value{
				{"BASE TABLE", "InnoDB", "biz_id", "bigint unsigned", "", int64(0), nil, "NO", "VIRTUAL GENERATED"},
				{"BASE TABLE", "InnoDB", "created_at", "datetime", "", int64(0), int64(0), "NO", ""},
			},
			wantErr: ErrStructure,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := &mysqlScript{query: func(q string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.HasPrefix(q, "SELECT VERSION()"):
					return mysqlRows("v,u,fk", []driver.Value{"8.0.32", "test@%", int64(1)}), nil
				case strings.HasPrefix(q, "SELECT @@global.partial_revokes"):
					return mysqlRows("p", []driver.Value{int64(0)}), nil
				case q == planSafetyQuery:
					return mysqlRows("g,a,tr,un", []driver.Value{int64(1), int64(1), int64(0), int64(0)}), nil
				case q == planUniqueIndexesQuery:
					return mysqlRows("name,seq,col,kind,sub,dir,nu,vis", tc.idxRows...), nil
				case strings.HasPrefix(q, planColumnsQuery):
					return mysqlRows("kind,eng,name,typ,coll,bytes,prec,null,extra", tc.colRows...), nil
				default:
					return nil, errors.New("unexpected query: " + q)
				}
			}}
			ukSpec := Spec{Target: target, Strategy: MySQLTime, TimeColumn: "created_at", CutoffUTC: cutoff, KeyIndex: "uk_biz"}
			_, err := inspectPlan(ctx, newScriptConn(t, s), ukSpec)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("case %s: err = %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}
}

type obUKScript struct {
	t           *testing.T
	keyIndex    string
	ukRows      [][]driver.Value
	colRows     [][]driver.Value
	localIdx    [][]driver.Value
	pages       map[string][][][]driver.Value
	pageIdx     map[string]int
	mu          sync.Mutex
	deleteSQLs  []string
	deleteArgs  [][]any
}

func (f *obUKScript) conn(id int64) *sql.Conn {
	f.t.Helper()
	if f.pageIdx == nil {
		f.pageIdx = map[string]int{}
	}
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
			return row("+00:00", int64(3000000), int64(3000000), int64(3000000), int64(1000000), int64(1))
		case q == obTableIDSQL:
			return row(int64(42))
		case q == "SELECT CURRENT_USER()":
			return row("test@%")
		case q == obPlanSafetyQuery:
			return row(1, 1, 0, 0)
		case q == obColumnsSQL:
			return mysqlRows("name,type,key,null,extra,collation,bytes,precision", f.colRows...), nil
		case q == obUniqueKeySQL:
			return mysqlRows("seq,col,prefix,dir,nu,kind,vis,comment", f.ukRows...), nil
		case q == obLocalIndexSQL:
			return mysqlRows("idx", []driver.Value{"idx_ts_uk"}), nil
		case q == obIndexIDSQL:
			return mysqlRows("idx,id,cnt", []driver.Value{"idx_ts_uk", int64(777), int64(1)}), nil
		case q == obIndexColsSQL:
			return mysqlRows("idx,seq,col,good", f.localIdx...), nil
		case q == obPartitionsSQL:
			return mysqlRows("p,m,e,sub", []driver.Value{"p0", "RANGE", "ts", nil}), nil
		case q == obTabletLocsSQL:
			return mysqlRows("p,tid,cnt", []driver.Value{"p0", int64(1001), int64(1)}), nil
		case strings.HasPrefix(q, "EXPLAIN "):
			if strings.Contains(q, "COUNT(*)") {
				return mysqlRows("Query Plan",
					[]driver.Value{"| ID | OPERATOR          | NAME              | EST.ROWS | COST |"},
					[]driver.Value{"| 0  | SCALAR GROUP BY   |                   | 1        | 1    |"},
					[]driver.Value{"| 1  |  SUBPLAN SCAN     | candidates        | 1        | 1    |"},
					[]driver.Value{"| 2  |   LIMIT           |                   | 1        | 1    |"},
					[]driver.Value{"| 3  |    TABLE RANGE SCAN | events(idx_ts_uk) | 1        | 1    |"},
					[]driver.Value{"partitions(p0) limit(?)"},
				), nil
			}
			return mysqlRows("Query Plan",
				[]driver.Value{"| ID | OPERATOR          | NAME              | EST.ROWS | COST |"},
				[]driver.Value{"| 0  | LIMIT             |                   | 1        | 1    |"},
				[]driver.Value{"| 1  |  TABLE RANGE SCAN | events(idx_ts_uk) | 1        | 1    |"},
				[]driver.Value{"partitions(p0) limit(?)"},
			), nil
		case q == "SHOW COUNT(*) WARNINGS":
			return row(0)
		case strings.Contains(q, "LIMIT 0 FOR UPDATE"):
			return mysqlRows("tenant"), nil
		case strings.Contains(q, "COUNT(*)"):
			return row(int64(2))
		case strings.Contains(q, "FROM `app`.`events`"):
			f.mu.Lock()
			idx := f.pageIdx["p0"]
			pages := f.pages["p0"]
			f.pageIdx["p0"] = idx + 1
			f.mu.Unlock()
			if idx >= len(pages) {
				return mysqlRows("ts,tenant,biz_id"), nil
			}
			return mysqlRows("ts,tenant,biz_id", pages[idx]...), nil
		default:
			return nil, errors.New("unexpected OB query: " + q)
		}
	}
	return newScriptConn(f.t, s)
}

func TestOBPartitionUniqueKeyPlanAndRun(t *testing.T) {
	ctx := context.Background()
	cutoff := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	validCols := [][]driver.Value{
		{"tenant", "varchar(16)", "", "NO", "", "utf8mb4_bin", int64(64), int64(0)},
		{"biz_id", "bigint unsigned", "", "NO", "", "", int64(0), int64(0)},
		{"ts", "datetime", "", "NO", "", "", int64(0), int64(0)},
	}
	validUK := [][]driver.Value{
		{int64(1), "tenant", nil, "A", int64(0), "BTREE", "YES", "VALID"},
		{int64(2), "biz_id", nil, "A", int64(0), "BTREE", "YES", "VALID"},
	}
	validLocal := [][]driver.Value{
		{"idx_ts_uk", int64(1), "ts", true},
		{"idx_ts_uk", int64(2), "tenant", true},
		{"idx_ts_uk", int64(3), "biz_id", true},
	}

	// Rejections: nullable UK column, prefix UK, non-unique UK, incomplete local index.
	rejects := []struct {
		name     string
		cols     [][]driver.Value
		uk       [][]driver.Value
		localIdx [][]driver.Value
	}{
		{
			name: "nullable_uk_col",
			cols: [][]driver.Value{
				{"tenant", "varchar(16)", "", "YES", "", "utf8mb4_bin", int64(64), int64(0)},
				{"biz_id", "bigint unsigned", "", "NO", "", "", int64(0), int64(0)},
				{"ts", "datetime", "", "NO", "", "", int64(0), int64(0)},
			},
			uk:       validUK,
			localIdx: validLocal,
		},
		{
			name: "prefix_uk",
			cols: validCols,
			uk: [][]driver.Value{
				{int64(1), "tenant", int64(8), "A", int64(0), "BTREE", "YES", "VALID"},
				{int64(2), "biz_id", nil, "A", int64(0), "BTREE", "YES", "VALID"},
			},
			localIdx: validLocal,
		},
		{
			name: "non_unique_uk",
			cols: validCols,
			uk: [][]driver.Value{
				{int64(1), "tenant", nil, "A", int64(1), "BTREE", "YES", "VALID"},
				{int64(2), "biz_id", nil, "A", int64(1), "BTREE", "YES", "VALID"},
			},
			localIdx: validLocal,
		},
		{
			name: "incomplete_local_index_for_keyless_ob",
			cols: validCols,
			uk:   validUK,
			localIdx: [][]driver.Value{
				{"idx_ts_uk", int64(1), "ts", true},
			},
		},
	}

	for _, tc := range rejects {
		t.Run(tc.name, func(t *testing.T) {
			f := &obUKScript{t: t, keyIndex: "uk_tenant_biz", colRows: tc.cols, ukRows: tc.uk, localIdx: tc.localIdx}
			spec := Spec{
				Target:     Target{Resource: "ob-res", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events"},
				Strategy:   OBPartition,
				TimeColumn: "ts",
				CutoffUTC:  cutoff,
				KeyIndex:   "uk_tenant_biz",
			}
			_, err := (OBEngine{}).Plan(ctx, f.conn(101), spec, CountRequest{Cap: 100, Timeout: 2 * time.Second})
			if !errors.Is(err, ErrStructure) {
				t.Fatalf("case %s: err = %v, want ErrStructure", tc.name, err)
			}
		})
	}

	// Happy path: Plan + NewRun + Run with composite non-null UK on keyless OB partitioned table.
	f := &obUKScript{
		t:        t,
		keyIndex: "uk_tenant_biz",
		colRows:  validCols,
		ukRows:   validUK,
		localIdx: validLocal,
		pages: map[string][][][]driver.Value{
			"p0": {
				{
					{[]byte("2026-02-01 00:00:00"), []byte("t1"), []byte("10")},
				},
				{
					{[]byte("2026-02-02 00:00:00"), []byte("t1"), []byte("11")},
				},
			},
		},
	}
	spec := Spec{
		Target:     Target{Resource: "ob-res", ServerUUID: "ob-tenant:bound-target:1002", Schema: "app", Table: "events"},
		Strategy:   OBPartition,
		TimeColumn: "ts",
		CutoffUTC:  cutoff,
		KeyIndex:   "uk_tenant_biz",
	}
	var eng OBEngine
	plan, err := eng.Plan(ctx, f.conn(101), spec, CountRequest{Cap: 100, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("OBEngine.Plan failed: %v", err)
	}
	if plan.Spec.KeyIndex != "uk_tenant_biz" || len(plan.PK) != 2 || plan.PK[0].Name != "tenant" || plan.PK[1].Name != "biz_id" || plan.Index != "idx_ts_uk" {
		t.Fatalf("unexpected OB UK plan: %+v", plan)
	}

	writerConn := f.conn(102)
	sess, err := eng.Acquire(ctx, writerConn, plan.Spec.Target, "worker-1")
	if err != nil {
		t.Fatalf("OBEngine.Acquire failed: %v", err)
	}
	runner, err := eng.NewRun(ctx, []*sql.Conn{writerConn}, OBRequest{
		Binding: Binding{TaskID: "1", RunID: "10", UnitID: "20", ApprovedDigest: plan.Digest, Epoch: 1},
		Plan:    plan,
		Writers: []Session{sess},
		Window:  Window{Unlimited: true},
		Remaining: Limits{
			BatchSize:  1,
			RowsPerSec: 1000,
			Statement:  2 * time.Second,
			Receipt:    2 * time.Second,
		},
		NextNumber: 1,
	}, OBHooks{
		BeforeBatch: func(context.Context, Batch) error { return nil },
		BeforeStatement: func(_ context.Context, b Batch) (StatementPermit, error) {
			return StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil
		},
		AfterCommit: func(context.Context, Receipt) error { return nil },
	})
	if err != nil {
		t.Fatalf("OBEngine.NewRun failed: %v", err)
	}
	res, err := runner.Run(ctx)
	if err != nil || res.Reason != oak.ControlledExhausted || res.ConfirmedRows != 2 || res.Batches != 2 {
		t.Fatalf("OBEngine.Run = (%+v, %v), want exhausted 2 rows / 2 batches", res, err)
	}
	if len(f.deleteSQLs) != 2 || !strings.Contains(f.deleteSQLs[0], "(`tenant`,`biz_id`) IN ((?,?))") {
		t.Fatalf("unexpected OB UK delete SQLs: %v", f.deleteSQLs)
	}
}
