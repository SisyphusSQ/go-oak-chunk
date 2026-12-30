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
)

func TestTiDBDatePrefixOptIn(t *testing.T) {
	spec := groupSpec()
	cfg := spec.TiDBScan
	cfg.PrimaryReadTimeout = 4 * time.Second
	raw, err := json.Marshal(cfg)
	if err != nil || strings.Contains(string(raw), "GroupDatePrefix") || strings.Contains(string(raw), "SampleFromHigh") {
		t.Fatal("changed existing encoding", err)
	}
	old, err := planHash(spec)
	if err != nil {
		t.Fatal(err)
	}
	cfg.GroupDatePrefix = true
	prefix, err := planHash(spec)
	if err != nil || prefix == old || !tidbValidSpec(spec) {
		t.Fatal("missing prefix binding", err)
	}
	cfg.SampleFromHigh = true
	upper, err := planHash(spec)
	if err != nil || upper == old || upper == prefix {
		t.Fatal("missing sample binding", err)
	}
	cfg.GroupIndex = ""
	if tidbValidSpec(spec) {
		t.Fatal("accepted a prefix without an index")
	}
}

func TestTiDBDatePrefixCursor(t *testing.T) {
	f := newGroupedFixture(t)
	if err := f.preview(); err != nil {
		t.Fatal(err)
	}
	p := f.req.Plan
	p.Spec.TiDBScan.GroupDatePrefix = true
	p.GroupColumns = p.GroupColumns[:2]
	pos := tidbPosition{ordinal: 1, id: []byte("7")}
	pos.fields[0] = sql.NullString{String: "a  ", Valid: true}
	pos.fields[1] = sql.NullString{String: "2025-12-31", Valid: true}
	cur := pos.cursor()
	got, err := p.decodePosition(cur)
	if err != nil || got.fields != pos.fields || string(got.id) != "7" {
		t.Fatal(err)
	}
	for _, idx := range []int{3, 4} {
		for _, tag := range [][]byte{nil, {1}, {0, 0}, {1, 'x'}} {
			bad := copyCursor(cur)
			bad.Key[idx] = tag
			if _, err := p.decodePosition(bad); !errors.Is(err, ErrCursor) {
				t.Fatal("unbound suffix accepted", idx, tag)
			}
		}
	}
	for _, raw := range []bool{false, true} {
		p.noPad = raw
		want := "a"
		if raw {
			want = "a  "
		}
		q, err := p.groupQuery(pos, 5)
		if err != nil || len(q.args) != 5 || q.args[0] != want || q.args[1] != "2025-12-31" ||
			!strings.Contains(q.stmt, " >= ?") || !strings.Contains(q.stmt, " <= ? ORDER BY ") ||
			!strings.HasPrefix(q.lower, "[\""+want+"\" \"2025-12-31\",") {
			t.Fatal("incomplete date bound", q, err)
		}
		if p.groupOrder(pos.fields[0]) != want {
			t.Fatal("unexpected collation key")
		}
	}
	prev := pos
	prev.fields[1].String = "2026-01-01"
	if p.advances(prev, pos) {
		t.Fatal("backwards date")
	}
	prev.fields[1] = pos.fields[1]
	prev.id = []byte("8")
	if !p.advances(prev, pos) {
		t.Fatal("an equal date need not be ordered by the handle")
	}
}

func TestTiDBFirstPageBudget(t *testing.T) {
	f := newGroupedFixture(t)
	if err := f.preview(); err != nil {
		t.Fatal(err)
	}
	p := f.req.Plan
	p.Spec.TiDBScan.GroupDatePrefix = true
	p.GroupColumns = p.GroupColumns[:2]
	pos := tidbPosition{ordinal: 1}
	pos.fields[0] = sql.NullString{String: "a", Valid: true}
	check := func(want string) {
		t.Helper()
		q, err := p.groupQuery(pos, 8)
		if err != nil || !strings.Contains(q.stmt, "MAX_EXECUTION_TIME("+want+")") {
			t.Fatal(q.stmt, err)
		}
	}
	check("3000")
	if err := json.Unmarshal([]byte(`{"FirstPageReadTimeout":5000000000}`), p.Spec.TiDBScan); err != nil {
		t.Fatal(err)
	}
	check("5000")
	pos.ordinal = 2
	check("5000")
	pos.id = []byte("7")
	pos.fields[1] = sql.NullString{String: "2025-12-31", Valid: true}
	check("3000")
}

func TestTiDBFirstPageLimits(t *testing.T) {
	s := groupSpec()
	cfg := s.TiDBScan
	raw, err := json.Marshal(cfg)
	if err != nil || strings.Contains(string(raw), "FirstPageReadTimeout") {
		t.Fatal("legacy encoding changed", err)
	}
	cfg.FirstPageReadTimeout = time.Second
	if tidbValidSpec(s) {
		t.Fatal("first page without date prefix")
	}
	cfg.GroupDatePrefix = true
	for _, d := range []time.Duration{-time.Second, time.Microsecond, 5*time.Second + time.Millisecond} {
		cfg.FirstPageReadTimeout = d
		if tidbValidSpec(s) {
			t.Fatal("invalid first page budget", d)
		}
	}
	cfg.FirstPageReadTimeout = 0
	old, err := planHash(s)
	if err != nil {
		t.Fatal(err)
	}
	cfg.FirstPageReadTimeout = 5 * time.Second
	if hash, err := planHash(s); err != nil || hash == old || !tidbValidSpec(s) {
		t.Fatal("unbound first page", err)
	}
	for _, mode := range []string{"preview", "run", "parent", "failed", "short"} {
		t.Run(mode, func(t *testing.T) {
			f := newGroupedFixture(t)
			if err := f.preview(); err != nil {
				t.Fatal(err)
			}
			p := f.req.Plan
			p.Spec.TiDBScan.GroupDatePrefix = true
			p.Spec.TiDBScan.FirstPageReadTimeout = 5 * time.Second
			p.GroupColumns = p.GroupColumns[:2]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			want := 5 * time.Second
			if mode == "run" {
				want = 3 * time.Second
			}
			if mode == "parent" {
				short, done := context.WithTimeout(ctx, time.Second)
				defer done()
				ctx, want = short, time.Second
			}
			if mode == "short" {
				p.Spec.TiDBScan.FirstPageReadTimeout = time.Second
				want = time.Second
			}
			var reads, explains int
			conn := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, q string) {
					end, ok := op.Deadline()
					left := time.Until(end)
					if strings.HasPrefix(q, "EXPLAIN ") {
						explains++
						if !ok || left > 3*time.Second {
							t.Fatal("changed explain budget", left)
						}
						return
					}
					reads++
					if !ok || left > want || left < want-500*time.Millisecond {
						t.Fatal("unexpected deadline", left, want)
					}
				},
				query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
					if strings.HasPrefix(q, "EXPLAIN ") {
						return f.query(q, a)
					}
					if mode == "failed" {
						return nil, errors.New("query failed")
					}
					return mysqlRows("ts,id"), nil
				},
			})
			l := newTiDBLimiter(p.Spec.TiDBScan, 3*time.Second, nil)
			_, err := p.groupPage(ctx, conn, l, tidbPosition{ordinal: 1}, 8, mode != "run")
			if (err != nil) != (mode == "failed") || explains != 1 || reads != 1 || l.stats.Requests != 2 {
				t.Fatal(err, explains, reads, l.stats)
			}
		})
	}
}
