package periodic

import (
	"database/sql"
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
