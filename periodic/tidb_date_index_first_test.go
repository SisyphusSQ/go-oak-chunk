package periodic

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestTiDBDateIndexFirstPage(t *testing.T) {
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"ts", "n"}
	p.GroupColumns = []TiDBGroupColumn{{Column: p.Time, Nullable: true}}
	p.HighKey = [][]byte{[]byte("17")}
	p.Spec.TiDBScan.FirstPageReadTimeout = 5 * time.Second
	pos := tidbPosition{ordinal: 1}
	if q := p.dateIndexQuery(pos, 1, 17); !strings.Contains(q.stmt, "MAX_EXECUTION_TIME(3000)") {
		t.Fatal("default changed")
	}
	p.firstRead = 8 * time.Second
	q := p.dateIndexQuery(pos, 1, 17)
	if p.firstPageReadTimeout(pos) != 8*time.Second || !strings.Contains(q.stmt, "MAX_EXECUTION_TIME(8000)") {
		t.Fatal("date-leading first page lost the fresh budget", q.stmt)
	}
	pos.id = []byte("1")
	pos.fields[1] = sql.NullString{String: "2025-02-01", Valid: true}
	q = p.dateIndexQuery(pos, 1, 17)
	if p.firstPageReadTimeout(pos) != 0 || !strings.Contains(q.stmt, "MAX_EXECUTION_TIME(3000)") {
		t.Fatal("resumed page gained time")
	}
}

func TestTiDBDateIndexOneFullRead(t *testing.T) {
	base := dateFixture(t)
	base.Index, base.Prefix = "by_time", []string{"ts", "n"}
	base.GroupColumns = []TiDBGroupColumn{{Column: base.Time, Nullable: true}}
	base.firstRead, base.continued, base.probeHit = 8*time.Second, true, true
	for _, mode := range []string{"hit", "short", "no probe", "disabled", "continued", "group", "later"} {
		t.Run(mode, func(t *testing.T) {
			r := &tidbRun{plan: base}
			pos := tidbPosition{ordinal: 1}
			deadline := 20 * time.Second
			switch mode {
			case "short":
				deadline = 11 * time.Second
			case "no probe":
				r.plan.probeHit = false
			case "disabled":
				r.plan.continued = false
			case "continued":
				pos.id = []byte("3")
			case "group":
				pos.fields[0] = sql.NullString{Valid: true, String: "a"}
			case "later":
				pos.ordinal++
			}
			ctx, cancel := context.WithTimeout(context.Background(), deadline)
			defer cancel()
			want := 8 * time.Second
			if mode == "hit" {
				want = 12 * time.Second
			}
			if got := r.groupReadPlan(ctx, pos); got.firstRead != want || r.plan.probeHit {
				t.Fatal("unexpected full read", got.firstRead, r.plan.probeHit)
			}
			if got := r.groupReadPlan(context.Background(), tidbPosition{ordinal: 1}); got.firstRead != 8*time.Second {
				t.Fatal("repeated allowance")
			}
		})
	}
}

func TestTiDBDateIndexHintChecks(t *testing.T) {
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"ts", "n"}
	p.GroupColumns = []TiDBGroupColumn{{Column: p.Time, Nullable: true}}
	p.Spec.TiDBScan.PageRows = 4
	p.ScanStats = &TiDBScanStats{MaxLatency: tidbSlowScan - 1}
	digest, err := p.digest()
	if err != nil {
		t.Fatal(err)
	}
	p.Digest = digest
	pos := tidbPosition{ordinal: 1, id: []byte("6")}
	pos.fields[1] = sql.NullString{String: "2025-02-01", Valid: true}
	c := Cursor{Version: p.Version, Digest: p.Digest, RunID: "previous", Number: 2, Confirmed: 4, Key: pos.cursor().Key}
	if p.DateIndexHint(c) != nil {
		t.Fatal("fast single page")
	}
	c.Confirmed++
	h := p.DateIndexHint(c)
	if h == nil || h.forPlan(p).Valid {
		t.Fatal("missing or cross-mode hint")
	}
	first := tidbPosition{ordinal: 1}
	if h.probeDate(p, first, 1).Valid {
		t.Fatal("opt-out")
	}
	p.firstRead = 8 * time.Second
	if h.probeDate(p, first, 1) != pos.fields[1] || h.probeDate(p, first, 2).Valid || h.probeDate(p, pos, 1).Valid {
		t.Fatal("wrong probe scope")
	}
	for _, mode := range []string{"foreign", "empty", "group", "end", "cutoff", "invalid", "past_high", "grouped_plan", "no_stats"} {
		bad, plan := c, p
		bad.Key = append([][]byte(nil), c.Key...)
		switch mode {
		case "foreign":
			bad.Digest = "other"
		case "empty":
			bad.Confirmed = 0
		case "group":
			bad.Key[1] = []byte("\x01g")
		case "end":
			bad.Key[0] = []byte("end/1")
		case "cutoff":
			bad.Key[2] = []byte("\x01" + tidbCutoff(p.Plan))
		case "invalid":
			bad.Key[2] = []byte("\x012025-02-29")
		case "past_high":
			bad.Key[5] = []byte("999999999")
		case "grouped_plan":
			plan.ScanStats = &TiDBScanStats{Groups: 1}
		case "no_stats":
			plan.ScanStats = nil
		}
		if plan.DateIndexHint(bad) != nil {
			t.Fatal(mode)
		}
	}
	for _, v := range []TiDBPreview{
		{ProbeDateIndex: true, AllowDateIndex: true, ProbeFirstDate: true},
		{ProbeDateIndex: true, AllowDateIndex: true, FirstGroupReadTimeout: 8 * time.Second},
		{ProbeDateIndex: true, ProbeFirstDate: true, FirstGroupReadTimeout: 8 * time.Second},
	} {
		if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, p.Spec, CountRequest{}, v); !errors.Is(err, ErrPlan) {
			t.Fatal(err)
		}
	}
}
