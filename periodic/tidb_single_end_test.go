package periodic

import (
	"database/sql"
	"encoding/json"
	"testing"
	"time"
)

func TestTiDBSingleGroupEndHint(t *testing.T) {
	p, first, c := progressFixture(t)
	p.ScanStats.Groups = 1
	row := c
	end := tidbPosition{ordinal: 1}
	end.fields[0] = first.fields[0]
	c.Key = end.cursor().Key
	if p.SingleGroupDateHint(c) != nil || p.SingleGroupEndHint(row) != nil || p.FirstGroupHint(c) != nil {
		t.Fatal("unexpected evidence type")
	}
	h := p.SingleGroupEndHint(c)
	if h == nil || !h.dateOnly || !h.singleEnd || h.progress || h.dateIndex || h.date.String != tidbCutoff(p.Plan) {
		t.Fatal("missing confirmed cutoff")
	}
	for _, mode := range []string{"missing stats", "multiple", "single page", "bad digest", "moved high", "missing shape", "partition", "missing run", "short history", "noncanonical end", "later group", "null", "complex", "missing index", "bad spec", "non ISO", "different column", "bad count", "bad count state", "bad page size"} {
		current, cur, tail := p, c, end
		stats := *p.ScanStats
		current.ScanStats = &stats
		switch mode {
		case "missing stats":
			current.ScanStats = nil
		case "multiple":
			stats.Groups = 2
		case "single page":
			cur.Confirmed = 4
		case "bad digest":
			cur.Digest += "-"
		case "moved high":
			current.HighKey = [][]byte{[]byte("777")}
		case "missing shape":
			current.Shape = ""
		case "partition":
			cur.Partition = "s"
		case "missing run":
			cur.RunID = ""
		case "short history":
			cur.Number--
		case "noncanonical end":
			tail.fields[1] = first.fields[1]
		case "later group":
			tail.ordinal = 2
		case "null":
			tail.fields[0] = sql.NullString{}
		case "complex":
			tail.fields[0].String = "a b"
		case "missing index":
			current.Index = ""
		case "bad spec":
			current.Spec.TiDBScan = nil
		case "non ISO", "different column":
			current.GroupColumns = append([]TiDBGroupColumn(nil), p.GroupColumns...)
			if mode == "non ISO" {
				current.Time.SQLType = "date"
				current.GroupColumns[1].Column = current.Time
			} else {
				current.GroupColumns[1].Name += "_other"
			}
			cur.Digest, _ = current.digest()
			current.Digest = cur.Digest
		case "bad count":
			current.Count.Rows++
		case "bad count state":
			current.Count.State = "exact"
		case "bad page size":
			cfg := *current.Spec.TiDBScan
			cfg.PageRows = 0
			current.Spec.TiDBScan = &cfg
		}
		cur.Key = tail.cursor().Key
		if current.SingleGroupEndHint(cur) != nil {
			t.Fatal("unexpected hint", mode)
		}
	}
	current := p
	current.Spec.CutoffUTC = current.Spec.CutoffUTC.AddDate(0, 0, 1)
	current.firstGroup, current.highGroup = h.split, h.split
	end.lastPreview = true
	for _, mode := range []string{"day", "same", "gap", "earlier cutoff", "drift", "recreated", "new high group", "not singleton", "new earlier group", "empty", "resume", "two rows", "cold", "group name", "later group", "padded", "changed date"} {
		plan, hint, pos, limit := current, *h, end, int64(1)
		switch mode {
		case "same":
			plan.Spec.CutoffUTC = p.Spec.CutoffUTC
		case "gap":
			plan.Spec.CutoffUTC = plan.Spec.CutoffUTC.AddDate(0, 0, 1)
		case "earlier cutoff":
			plan.Spec.CutoffUTC = p.Spec.CutoffUTC.AddDate(0, 0, -1)
		case "drift":
			plan.Shape += "changed"
		case "recreated":
			plan.Spec.Target.TableID += "0"
		case "new high group":
			plan.highGroup.String = "later"
		case "not singleton":
			pos.lastPreview = false
		case "new earlier group":
			pos.fields[0].String = "early"
		case "empty":
			pos.emptyPreview = true
		case "resume":
			pos.id = []byte("1")
		case "two rows":
			limit = 2
		case "cold":
			plan.firstGroup = sql.NullString{}
		case "group name":
			hint.column += "other"
		case "later group":
			pos.ordinal++
		case "padded":
			pos.fields[0].String += " "
		case "changed date":
			hint.date.String = plan.dateBoundary().Add(-48 * time.Hour).Format(time.DateOnly)
		}
		if got := hint.probeDate(plan, pos, limit); got.Valid != (mode == "day") || got.Valid && got != h.date {
			t.Fatal("unexpected date probe", mode)
		}
	}
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var decoded TiDBPlan
	if json.Unmarshal(data, &decoded) != nil || decoded.SingleGroupEndHint(c) == nil {
		t.Fatal("stored plan no longer verifies")
	}
}
