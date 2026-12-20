package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func TestForceIndexValidateSpec(t *testing.T) {
	cutoff := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	base := func(strategy Strategy, force string) Spec {
		return Spec{
			Target:     Target{Resource: "res", ServerUUID: "uuid", Schema: "db", Table: "tbl"},
			Strategy:   strategy,
			TimeColumn: "ts",
			CutoffUTC:  cutoff,
			ForceIndex: force,
		}
	}

	for _, st := range []Strategy{MySQLTime, MySQLPartition, OBTime, OBPartition} {
		if err := validateSpecFor(base(st, ""), st); err != nil {
			t.Fatalf("%s empty ForceIndex: %v", st, err)
		}
		if err := validateSpecFor(base(st, "idx_ts_alt"), st); err != nil {
			t.Fatalf("%s valid ForceIndex: %v", st, err)
		}
		for _, bad := range []string{"PRIMARY", "primary", "Primary", "bad-name", "idx;drop", "1idx", "a.b"} {
			if err := validateSpecFor(base(st, bad), st); !errors.Is(err, ErrPlan) {
				t.Fatalf("%s bad ForceIndex %q: got %v, want ErrPlan", st, bad, err)
			}
		}
	}

	for _, st := range []Strategy{MySQLPrimary, OBPrimary} {
		if err := validateSpecFor(base(st, "idx_ts"), st); !errors.Is(err, ErrPlan) {
			t.Fatalf("%s non-empty ForceIndex: got %v, want ErrPlan", st, err)
		}
	}
	if tidbValidSpec(base(TiDBTuple, "idx_ts")) {
		t.Fatal("TiDBTuple accepted non-empty ForceIndex")
	}
}

func TestForcedIndexesAndShape(t *testing.T) {
	indexes := map[string][]string{
		"PRIMARY":    {"id"},
		"idx_a":      {"ts"},
		"idx_b":      {"ts", "id"},
		"idx_hidden": nil,
	}
	emptySpec := Spec{}
	if got := forcedIndexes(emptySpec, indexes); len(got) != len(indexes) {
		t.Fatalf("empty ForceIndex altered candidates: %v", got)
	}
	if got := forcedIndexes(Spec{ForceIndex: "idx_b"}, indexes); len(got) != 1 || len(got["idx_b"]) != 2 {
		t.Fatalf("forcedIndexes(idx_b) = %v", got)
	}
	for _, miss := range []string{"IDX_B", "idx_missing", "idx_hidden"} {
		if got := forcedIndexes(Spec{ForceIndex: miss}, indexes); got != nil {
			t.Fatalf("forcedIndexes(%q) = %v, want nil", miss, got)
		}
	}

	h1, err := planHash("v", "s", 1)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := planHash(forcedShape(Spec{}, "v", "s", 1)...)
	if err != nil {
		t.Fatal(err)
	}
	if h1 != h2 {
		t.Fatalf("empty ForceIndex changed shape hash: %s != %s", h1, h2)
	}
	h3, err := planHash(forcedShape(Spec{ForceIndex: "idx_b"}, "v", "s", 1)...)
	if err != nil {
		t.Fatal(err)
	}
	if h3 == h1 {
		t.Fatal("non-empty ForceIndex did not change shape hash")
	}
}

func TestOBGlobalIndexExplainAndSQL(t *testing.T) {
	p := OBPlan{
		Plan: Plan{
			Spec: Spec{
				Target:     Target{Resource: "r", ServerUUID: "ob-tenant:bound-target:1002", Schema: "db", Table: "tbl", TableID: "500085", AccountDigest: "acct"},
				Strategy:   OBPartition,
				TimeColumn: "ts",
				CutoffUTC:  time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
				ForceIndex: "ix_ts_global",
			},
			Version: string(OBPartition),
			Digest:  "d1",
			Index:   "ix_ts_global",
			Time:    Column{Name: "ts", SQLType: "datetime"},
			PK:      []Column{{Name: "id", SQLType: "bigint"}},
			Count:   Count{State: "exact", Rows: 2, At: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)},
		},
		Partitions:  []string{""},
		Tablets:     map[string]int64{"": 1152921504606847003},
		IndexID:     500087,
		GlobalIndex: true,
	}

	body, args, err := obSelect(p, "", nil, 2)
	if err != nil {
		t.Fatalf("obSelect global: %v", err)
	}
	if strings.Contains(body, "PARTITION (") || !strings.Contains(body, "FORCE INDEX (`ix_ts_global`)") || !strings.Contains(body, "ORDER BY `ts`,`id` LIMIT ?") {
		t.Fatalf("unexpected global obSelect SQL: %s args=%v", body, args)
	}
	if _, _, err := obSelect(p, "p0", nil, 2); !errors.Is(err, ErrCursor) {
		t.Fatalf("obSelect global non-empty part: got %v, want ErrCursor", err)
	}
	after := Cursor{Partition: "", TimeUTC: time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC), Key: [][]byte{[]byte("1")}}
	body2, args2, err := obSelect(p, "", &after, 2)
	if err != nil {
		t.Fatalf("obSelect global resume: %v", err)
	}
	if !strings.Contains(body2, "(`ts`,`id`) > (?,?)") || len(args2) != 4 {
		t.Fatalf("unexpected global resume SQL: %s args=%v", body2, args2)
	}
	delBody, delArgs, err := obDelete(p, "", []Cursor{after}, Window{Unlimited: true})
	if err != nil {
		t.Fatalf("obDelete global: %v", err)
	}
	if strings.Contains(delBody, "PARTITION (") || !strings.Contains(delBody, "LIMIT ?") || len(delArgs) != 3 {
		t.Fatalf("unexpected global obDelete SQL: %s args=%v", delBody, delArgs)
	}

	// Verify obExplain accepts unpartitioned global index plan and rejects unsafe ones.
	globalSelectPlan := []string{
		"Query Plan",
		"|ID|OPERATOR        |NAME             |EST.ROWS|EST.TIME(us)|",
		"|0 |TABLE RANGE SCAN|tbl(ix_ts_global)|2       |5           |",
		"0 - output([tbl.ts], [tbl.id]), partitions(p0)",
		"    limit(2), offset(nil), is_index_back=false, is_global_index=true,",
	}
	globalCountPlan := []string{
		"Query Plan",
		"|ID|OPERATOR         |NAME             |EST.ROWS|EST.TIME(us)|",
		"|0 |SCALAR GROUP BY  |                 |1       |7           |",
		"|1 |+-SUBPLAN SCAN   |c                |2       |7           |",
		"|2 |  +-TABLE RANGE SCAN|tbl(ix_ts_global)|2       |5           |",
		"2 - access(nil), partitions(p0)",
		"    limit(10), offset(nil), is_index_back=false, is_global_index=true,",
	}
	globalNoPartPlan := []string{
		"Query Plan",
		"|ID|OPERATOR        |NAME             |EST.ROWS|EST.TIME(us)|",
		"|0 |TABLE RANGE SCAN|tbl(ix_ts_global)|2       |5           |",
		"0 - output([tbl.ts], [tbl.id])",
		"    limit(2), offset(nil), is_index_back=false, is_global_index=true,",
	}
	localFallbackPlan := []string{
		"Query Plan",
		"|ID|OPERATOR        |NAME             |EST.ROWS|EST.TIME(us)|",
		"|0 |TABLE RANGE SCAN|tbl(ix_ts_global)|2       |5           |",
		"0 - partitions(p0), limit(2), is_index_back=false, is_global_index=false,",
	}
	pxPlan := []string{
		"Query Plan",
		"|ID|OPERATOR                   |NAME             |EST.ROWS|EST.TIME(us)|",
		"|0 |LIMIT                      |                 |2       |7           |",
		"|1 |+-PX COORDINATOR MERGE SORT|                 |2       |7           |",
		"|2 |  +-TABLE RANGE SCAN       |tbl(ix_ts_global)|2       |5           |",
		"2 - partitions(p[0-1]), limit(2), is_index_back=false, is_global_index=true,",
	}
	multiPartPlan := []string{
		"Query Plan",
		"|ID|OPERATOR        |NAME             |EST.ROWS|EST.TIME(us)|",
		"|0 |TABLE RANGE SCAN|tbl(ix_ts_global)|2       |5           |",
		"0 - partitions(p[0-1]), limit(2), is_index_back=false, is_global_index=true,",
	}
	fullScanPlan := []string{
		"Query Plan",
		"|ID|OPERATOR       |NAME             |EST.ROWS|EST.TIME(us)|",
		"|0 |TABLE FULL SCAN|tbl(ix_ts_global)|2       |5           |",
		"0 - partitions(p0), limit(2), is_index_back=false, is_global_index=true,",
	}
	sortPlan := []string{
		"Query Plan",
		"|ID|OPERATOR        |NAME             |EST.ROWS|EST.TIME(us)|",
		"|0 |TOP-N SORT      |                 |2       |5           |",
		"|1 |TABLE RANGE SCAN|tbl(ix_ts_global)|2       |5           |",
		"1 - partitions(p0), limit(2), is_index_back=false, is_global_index=true,",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runExplain := func(plan OBPlan, lines []string, count bool) error {
		q := &explainStub{lines: lines}
		return obExplain(ctx, q, plan, "1 FROM db.tbl", nil, count)
	}

	if err := runExplain(p, globalSelectPlan, false); err != nil {
		t.Fatalf("global select plan rejected: %v", err)
	}
	if err := runExplain(p, globalNoPartPlan, false); err != nil {
		t.Fatalf("global select plan without partitions() rejected: %v", err)
	}
	if err := runExplain(p, globalCountPlan, true); err != nil {
		t.Fatalf("global count plan rejected: %v", err)
	}
	for name, lines := range map[string][]string{
		"local_fallback": localFallbackPlan,
		"px_merge_sort":  pxPlan,
		"multi_part":     multiPartPlan,
		"full_scan":      fullScanPlan,
		"sort":           sortPlan,
	} {
		if err := runExplain(p, lines, false); !errors.Is(err, ErrStructure) {
			t.Fatalf("global unsafe plan %s: got %v, want ErrStructure", name, err)
		}
	}

	// Local plan must still reject is_global_index=true.
	localPlan := p
	localPlan.GlobalIndex = false
	localPlan.Partitions = []string{"p0", "p1"}
	if err := runExplain(localPlan, globalSelectPlan, false); !errors.Is(err, ErrStructure) {
		t.Fatalf("local plan accepted is_global_index=true: %v", err)
	}

	// obMatch distinguishes GlobalIndex.
	other := p
	other.GlobalIndex = false
	if obMatch(p, other) {
		t.Fatal("obMatch ignored GlobalIndex difference")
	}

	// obValidate enforces GlobalIndex invariants.
	req := OBRequest{
		Binding:   Binding{TaskID: "t", RunID: "r", UnitID: "u", ApprovedDigest: "d1", Epoch: 1},
		Plan:      p,
		Window:    Window{Unlimited: true},
		Remaining: Limits{BatchSize: 2, RowsPerSec: 10, Statement: time.Second, Receipt: time.Second},
		NextNumber: 1,
	}
	if err := obValidate(req); err != nil {
		t.Fatalf("obValidate valid global request: %v", err)
	}
	badReq := req
	badReq.Plan.Spec.ForceIndex = ""
	if err := obValidate(badReq); !errors.Is(err, ErrPlan) {
		t.Fatalf("obValidate global without ForceIndex: got %v, want ErrPlan", err)
	}
	badReq = req
	badReq.Plan.Partitions = []string{"p0"}
	if err := obValidate(badReq); !errors.Is(err, ErrPlan) {
		t.Fatalf("obValidate global with non-empty partition: got %v, want ErrPlan", err)
	}
}

type explainStub struct {
	lines []string
}

func (e *explainStub) QueryContext(context.Context, string, ...any) (*sql.Rows, error) {
	db := sql.OpenDB(&staticRowsConnector{cols: []string{"Query Plan"}, lines: e.lines})
	defer db.Close()
	return db.Query("EXPLAIN")
}

func (e *explainStub) QueryRowContext(context.Context, string, ...any) *sql.Row {
	db := sql.OpenDB(&staticRowsConnector{cols: []string{"Query Plan"}, lines: e.lines})
	defer db.Close()
	return db.QueryRow("EXPLAIN")
}

type staticRowsConnector struct {
	cols  []string
	lines []string
}

func (c *staticRowsConnector) Connect(context.Context) (driver.Conn, error) {
	return &staticRowsConn{cols: c.cols, lines: c.lines}, nil
}
func (c *staticRowsConnector) Driver() driver.Driver { return nil }

type staticRowsConn struct {
	cols  []string
	lines []string
}

func (c *staticRowsConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *staticRowsConn) Close() error                        { return nil }
func (c *staticRowsConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (c *staticRowsConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &staticRows{cols: c.cols, lines: c.lines}, nil
}

type staticRows struct {
	cols  []string
	lines []string
	idx   int
}

func (r *staticRows) Columns() []string { return r.cols }
func (r *staticRows) Close() error      { return nil }
func (r *staticRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.lines) {
		return io.EOF
	}
	dest[0] = r.lines[r.idx]
	r.idx++
	return nil
}
