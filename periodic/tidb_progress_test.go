package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func progressFixture(t *testing.T) (TiDBPlan, tidbPosition, Cursor) {
	t.Helper()
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"g", "ts"}
	p.GroupColumns = []TiDBGroupColumn{{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}}, {Column: p.Time}}
	cfg := p.Spec.TiDBScan
	cfg.PageRows, cfg.FirstPageReadTimeout, cfg.GroupReadTimeout = 4, 5*time.Second, 5*time.Second
	p.ScanStats = &TiDBScanStats{Groups: 3}
	p.Count.State, p.Count.Rows = "at_least", 1
	var err error
	p.Digest, err = p.digest()
	if err != nil {
		t.Fatal(err)
	}
	first := tidbPosition{ordinal: 1, id: []byte("6")}
	first.fields[0] = sql.NullString{String: "middle", Valid: true}
	first.fields[1] = sql.NullString{String: "2025-02-01", Valid: true}
	return p, first, Cursor{Version: p.Version, Digest: p.Digest, RunID: "current", Number: 4, Confirmed: 9, Key: first.cursor().Key}
}

func TestTiDBProgressSplit(t *testing.T) {
	p, first, c := progressFixture(t)
	prior := p.FirstGroupHint(c)
	if prior == nil || !prior.date.Valid {
		t.Fatal("missing prior row")
	}
	last := tidbPosition{ordinal: 1}
	last.fields[0] = first.fields[0]
	next := first
	next.ordinal = 2
	next.fields[0].String = "next"
	for _, mode := range []string{"end", "later", "late end", "same", "reversed", "no prior", "drift", "date index", "first row", "no receipt", "small", "digest", "shape", "bad cursor", "end with id", "single", "null", "unusual", "ordinal", "no ceiling", "missing key"} {
		t.Run(mode, func(t *testing.T) {
			plan, pos, cur, hint := p, next, c, *prior
			stats := *p.ScanStats
			plan.ScanStats = &stats
			h := &hint
			switch mode {
			case "end":
				pos = last
				h = nil
			case "late end":
				pos = tidbPosition{ordinal: 2}
				pos.fields[0] = next.fields[0]
			case "same":
				pos.fields[0] = first.fields[0]
			case "reversed":
				pos.fields[0].String = "before"
			case "no prior":
				h = nil
			case "drift":
				hint.target.TableID += "9"
			case "date index":
				hint.dateIndex = true
			case "first row":
				pos = first
			case "no receipt":
				cur.Confirmed = 0
			case "small":
				cur.Confirmed = 4
			case "digest":
				cur.Digest = "foreign"
			case "shape":
				plan.Shape += "!"
			case "single":
				stats.Groups = 1
			case "null":
				pos = last
				pos.fields[0] = sql.NullString{}
			case "unusual":
				pos = last
				pos.fields[0].String = "unsupported!"
			case "ordinal":
				pos.ordinal = 4
			case "no ceiling":
				plan.HighKey = nil
			case "missing key":
				cur.RunID = ""
			}
			cur.Key = pos.cursor().Key
			if mode == "bad cursor" {
				cur.Key[0] = []byte("row/0")
			}
			if mode == "end with id" {
				cur.Key = last.cursor().Key
				cur.Key[5] = []byte("1")
			}
			got := plan.ProgressGroupHint(cur, h)
			if mode != "end" && mode != "later" && mode != "late end" {
				if got != nil {
					t.Fatal("invalid progress was accepted")
				}
				return
			}
			if got == nil || !got.progress || got.forPlan(p) != first.fields[0] || got.date.Valid || got.dateIndex || p.FirstGroupHint(cur) != nil || !prior.date.Valid {
				t.Fatal("expected a split only")
			}
			evidence := plan.GroupProgress(cur)
			if evidence == nil || (evidence.FirstGroupHint(nil) != nil) != (mode == "end") {
				t.Fatal("invalid anchor")
			}
			raw, err := json.Marshal(evidence)
			var restored TiDBGroupProgress
			if err != nil || string(raw) != "{}" || json.Unmarshal(raw, &restored) != nil || restored.FirstGroupHint(h) != nil {
				t.Fatal("persisted transient group evidence")
			}
			// The result cannot carry a date from either checkpoint.
			future := p
			future.Shape += "!"
			if got.forPlan(future).Valid {
				t.Fatal("shape drift")
			}
		})
	}
}

func TestTiDBContinuedGroupReadBudget(t *testing.T) {
	p, pos, c := progressFixture(t)
	p.firstRead = 8 * time.Second
	for _, mode := range []string{"fresh", "off", "no preview", "short", "resume", "partial", "released", "primary", "date index", "other page limit", "no first budget", "no opt in", "group limit", "larger cap", "exact"} {
		t.Run(mode, func(t *testing.T) {
			curr := p
			scan := *p.Spec.TiDBScan
			curr.Spec.TiDBScan = &scan
			req := TiDBRequest{UseFreshGroupReadTimeout: true, UseContinuedGroupReadTimeout: true, Plan: p, NextNumber: 1, Remaining: Limits{Statement: 5 * time.Second}}
			switch mode {
			case "off":
				req.UseContinuedGroupReadTimeout = false
			case "no preview":
				b, _ := json.Marshal(p)
				var zero TiDBPlan
				if err := json.Unmarshal(b, &zero); err != nil {
					t.Fatal(err)
				}
				req.Plan = zero
			case "short":
				req.Remaining.Statement = 4 * time.Second
			case "resume":
				req.Resume = &c
			case "partial":
				req.Confirmed = 1
			case "released":
				req.NextNumber = 2
			case "primary":
				curr.GroupColumns = nil
			case "date index":
				curr.GroupColumns = curr.GroupColumns[1:]
			case "other page limit":
				scan.FirstPageReadTimeout = time.Second
			case "group limit":
				scan.GroupReadTimeout = 3 * time.Second
			case "larger cap":
				curr.Count.Rows = 2
			case "exact":
				curr.Count.State = "exact"
			case "no first budget":
				req.Plan.firstRead = 0
			case "no opt in":
				req.UseFreshGroupReadTimeout = false
			}
			curr.continued = req.allowContinuedRead(curr)
			if curr.continued != (mode == "fresh") {
				t.Fatal("unexpected opt-in")
			}
			if len(curr.GroupColumns) != 2 {
				return
			}
			before, err := p.groupQuery(pos, 4)
			if err != nil {
				t.Fatal(err)
			}
			after, err := curr.groupQuery(pos, 4)
			if err != nil {
				t.Fatal(err)
			}
			want := before.stmt
			if mode == "fresh" {
				want = strings.Replace(want, "TIME(3000)", "TIME(5000)", 1)
				if want == before.stmt {
					t.Fatal("no original hint")
				}
			}
			if after.stmt != want || before.lower != after.lower {
				t.Fatal("wrong continued read")
			}
			head := pos
			head.id = nil
			if curr.datePageSelect(head) != p.datePageSelect(head) {
				t.Fatal("first read changed")
			}
			curr.firstRead = 0
			raw, _ := json.Marshal(curr)
			var restored TiDBPlan
			if json.Unmarshal(raw, &restored) != nil || restored.continued {
				t.Fatal("continued read escaped into checkpoint")
			}
		})
	}
}

func TestTiDBContinuedDateIndexBudget(t *testing.T) {
	base, pos, c := progressFixture(t)
	base.GroupColumns = base.GroupColumns[1:]
	base.Prefix = base.Prefix[1:]
	base.firstRead = 8 * time.Second
	pos.fields[0] = sql.NullString{}
	old, err := base.groupQuery(pos, 2)
	if err != nil || !base.UsesDateIndex() || !strings.Contains(old.stmt, "TIME(3000)") {
		t.Fatal("date fixture", err)
	}
	for _, mode := range []string{"fresh", "off", "group only", "no fresh", "short", "released", "resume", "confirmed", "no preview", "wrong preview", "wrong index", "wrong page", "exact", "wide"} {
		t.Run(mode, func(t *testing.T) {
			p := base
			scan := *base.Spec.TiDBScan
			p.Spec.TiDBScan = &scan
			req := TiDBRequest{Plan: base, UseFreshGroupReadTimeout: true, UseContinuedDateIndexReadTimeout: true,
				Remaining: Limits{Statement: 5 * time.Second}, NextNumber: 1}
			switch mode {
			case "off":
				req.UseContinuedDateIndexReadTimeout = false
			case "group only":
				req.UseContinuedDateIndexReadTimeout, req.UseContinuedGroupReadTimeout = false, true
			case "no fresh":
				req.UseFreshGroupReadTimeout = false
			case "short":
				req.Remaining.Statement--
			case "released":
				req.NextNumber++
			case "resume":
				req.Resume = &c
			case "confirmed":
				req.Confirmed = 1
			case "no preview":
				req.Plan.firstRead = 0
			case "wrong preview":
				req.Plan.GroupColumns = nil
			case "wrong index":
				p.GroupColumns = nil
			case "wrong page":
				scan.FirstPageReadTimeout--
			case "exact":
				p.Count.State = "exact"
			case "wide":
				p.Count.Rows = 2
			}
			p.continued = req.allowContinuedRead(p)
			if p.continued != (mode == "fresh") {
				t.Fatal("wrong date index budget")
			}
			if !p.UsesDateIndex() {
				return
			}
			query, err := p.groupQuery(pos, 2)
			expected := old.stmt
			if mode == "fresh" {
				expected = strings.Replace(expected, "TIME(3000)", "TIME(5000)", 1)
			}
			if err != nil || query.stmt != expected || query.lower != old.lower || p.datePageSelect(tidbPosition{ordinal: 1}) != base.datePageSelect(tidbPosition{ordinal: 1}) {
				t.Fatal("date range or first page changed", err)
			}
		})
	}
}

func TestTiDBContinuedGroupInterruption(t *testing.T) {
	p, pos, _ := progressFixture(t)
	p.continued = true
	q, err := p.groupQuery(pos, 4)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"interrupted", "short parent", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			parent := 10 * time.Second
			if mode == "short parent" {
				parent = time.Second
			}
			ctx, cancel := context.WithTimeout(context.Background(), parent)
			defer cancel()
			var reads, explains int
			conn := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, stmt string) {
					deadline, ok := op.Deadline()
					if !ok || time.Until(deadline) > min(parent, 5*time.Second) || !strings.Contains(stmt, "MAX_EXECUTION_TIME(5000)") {
						t.Fatal("read exceeded parent or SQL budget")
					}
				},
				query: func(stmt string, args []driver.NamedValue) (driver.Rows, error) {
					if stmt == "EXPLAIN "+q.stmt {
						explains++
						return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:4"}, []driver.Value{"IndexRangeScan_2", "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)", "range:" + q.lower + ", keep order:true"}), nil
					}
					if stmt != q.stmt {
						t.Fatal("unexpected statement")
					}
					reads++
					return nil, &mysql.MySQLError{Number: 1317, Message: "interrupted"}
				},
			})
			if mode == "canceled" {
				cancel()
			}
			page, err := p.groupPage(ctx, conn, newTiDBLimiter(p.Spec.TiDBScan, 5*time.Second, nil), pos, 4, false)
			if len(page) > 0 || (mode == "canceled" && (!errors.Is(err, context.Canceled) || reads+explains != 0)) ||
				(mode != "canceled" && (!errors.Is(err, ErrCandidate) || reads != 1 || explains != 1)) {
				t.Fatal("unexpected continuation or retry", err, reads, explains)
			}
		})
	}
}
