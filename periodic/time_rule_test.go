package periodic

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"
)

func rulePlan(t *testing.T, rule, kind string) Plan {
	t.Helper()
	var target Target
	if err := json.Unmarshal([]byte(`{"TimeRule":"`+rule+`"}`), &target); err != nil {
		t.Fatal(err)
	}
	return Plan{Time: Column{SQLType: kind, Name: "dt"}, Spec: Spec{Target: target, TimeColumn: "dt", CutoffUTC: time.Date(2025, 12, 14, 16, 30, 0, 0, time.UTC)}}
}

func TestBeijingDateAndTimestamp(t *testing.T) {
	for _, tc := range []struct{ rule, kind, want string }{
		{"", "date", "2025-12-14"},
		{"beijing-v1", "varchar(32)", "2025-12-15"},
		{"beijing-v1", "date", "2025-12-15"},
		{"beijing-v1", "timestamp", "2025-12-15 00:30:00"},
		{"beijing-v1", "datetime", "2025-12-15 00:30:00"},
		{"beijing-utc-datetime-v1", "datetime", "2025-12-14 16:30:00"},
		{"beijing-utc-datetime-v1", "timestamp", "2025-12-15 00:30:00"},
	} {
		p := rulePlan(t, tc.rule, tc.kind)
		if got := tidbCutoff(p); got != tc.want {
			t.Errorf("%s %s: %s", tc.rule, tc.kind, got)
		}
	}
	p := rulePlan(t, "beijing-v1", "varchar(32)")
	for _, dt := range []string{"2025-12-14 23:59:59.999999", "2025-12-15"} {
		ok, err := tidbEligibleDate(sql.NullString{String: dt, Valid: true}, p)
		if err != nil || ok != (len(dt) > 10) {
			t.Errorf("%q: %v %v", dt, ok, err)
		}
	}
}

func TestBeijingSessionRule(t *testing.T) {
	for _, tc := range []struct {
		rule, zone string
		good       bool
	}{
		{"beijing-v1", "+08:00", true}, {"beijing-v1", "+00:00", false}, {"", "+08:00", false}, {"unknown", "+00:00", false},
	} {
		target := sessionExpected().Target
		if err := json.Unmarshal([]byte(`{"TimeRule":"`+tc.rule+`"}`), &target); err != nil {
			t.Fatal(err)
		}
		s := sessionIdentity(42)
		s.row[4] = tc.zone
		steps := []sessionStep{s}
		if tc.good {
			steps = append(steps, sessionTable(77))
		}
		_, err := inspectIdentity(context.Background(), sessionConn(t, steps...), target)
		if (err == nil) != tc.good {
			t.Errorf("%v: %v", tc, err)
		}
	}
}

func TestClockCursorAndBounds(t *testing.T) {
	for _, row := range []struct{ rule, want string }{
		{Beijing, "2025-12-15 00:30:00"},
		{BeijingUTCDatetime, "2025-12-14 16:30:00"},
	} {
		p := rulePlan(t, row.rule, "datetime(6)")
		p.Spec.Filters = []Filter{{Field: "dt", Op: "<", ValueType: "string", Values: []string{"2025-12-14T16:30:00Z"}}}
		_, args, err := primaryPredicate(p)
		if err != nil || len(args) != 2 || args[0] != row.want || args[1] != row.want {
			t.Fatal(row, args, err)
		}
		got, err := p.readClock([]byte(row.want + ".000001"))
		if err != nil || !got.Equal(p.Spec.CutoffUTC.Add(time.Microsecond)) || p.wall(got) != row.want+".000001" {
			t.Fatal(row, got, err)
		}
	}
}

func TestOBBeijingClockCheckpoint(t *testing.T) {
	p := obTest(t, true).req.Plan
	p.Spec.Target.TimeRule = Beijing
	p.PK = []Column{p.Time, p.PK[0], p.PK[1]}
	stamp := time.Date(2026, 1, 1, 0, 0, 0, 123456000, time.UTC)
	p.Spec.CutoffUTC = stamp.Truncate(time.Second).Add(time.Hour)
	wall := "2026-01-01 08:00:00.123456"
	c := Cursor{TimeUTC: stamp, Partition: "p0", Key: [][]byte{[]byte(wall), []byte("42"), []byte("001")}}
	_, args, err := obSelect(p, "p0", &c, 2)
	if err != nil || args[0] != "2026-01-01 09:00:00" || args[2] != wall {
		t.Fatalf("resume args %v %v", args, err)
	}
	_, args, err = obDelete(p, "p0", []Cursor{c}, Window{Unlimited: true})
	if err != nil || args[0] != "2026-01-01 09:00:00" || args[2] != wall {
		t.Fatalf("delete args %v %v", args, err)
	}
	c.Key[0] = []byte(pageTime(stamp))
	if _, err := obKeys(p, c); err == nil {
		t.Fatal("old UTC key accepted by a Beijing plan")
	}
}
