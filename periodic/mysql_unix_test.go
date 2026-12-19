package periodic

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestUnixContract(t *testing.T) {
	for _, rule := range []string{UnixSeconds, UnixMilliseconds} {
		p := pageFixture()
		p.Spec.Target.TimeRule = rule
		p.Spec.Filters = nil
		p.Time = Column{Name: "ts", SQLType: "bigint(20)"}
		cutoff := p.Spec.CutoffUTC.Unix()
		if rule == UnixMilliseconds {
			p.Spec.CutoffUTC = p.Spec.CutoffUTC.Add(123 * time.Millisecond)
			cutoff = p.Spec.CutoffUTC.UnixMilli()
		}
		sql, args, err := primaryPredicate(p)
		if err != nil || sql != "`ts` > 0 AND `ts` < ?" || len(args) != 1 || args[0] != cutoff || validateSpec(p.Spec) != nil {
			t.Fatal(sql, args, err)
		}
		for _, v := range []any{nil, int64(0), int64(-1), cutoff, cutoff + 1, "1.2", "001", "+1", "-2", "18446744073709551615", time.Now()} {
			if _, err = p.mysqlCandidate([]byte("1"), v); err == nil {
				t.Fatal("bad timestamp accepted", v)
			}
		}
		c, err := p.mysqlCandidate([]byte("9"), []byte(strconv.FormatInt(cutoff-1, 10)))
		if err != nil || c.TimeRule != rule || c.UnixTime == "" || !c.TimeUTC.IsZero() || p.mysqlAfter(c) != cutoff-1 {
			t.Fatal(c, err)
		}
		c = recoveryRoundTrip(t, c)
		if validateCursor(p, c) != nil {
			t.Fatal(c)
		}
		for _, bad := range []func(*Cursor){func(c *Cursor) { c.TimeRule = "" }, func(c *Cursor) { c.TimeUTC = time.Now() }, func(c *Cursor) { c.UnixTime = "" }} {
			x := c
			bad(&x)
			if validateCursor(p, x) == nil {
				t.Fatal(x)
			}
		}
		a, _ := p.mysqlCandidate([]byte("9"), "9")
		b, _ := p.mysqlCandidate([]byte("1"), "10")
		if !pageAdvances(p.PK[0], a, b) || pageAdvances(p.PK[0], b, a) {
			t.Fatal("decimal order")
		}
		s := p.Spec
		s.Strategy = TiDBTuple
		if !tidbValidSpec(s) {
			t.Fatal("TiDB rejected Unix")
		}
		badScan := s
		badScan.TiDBScan = &TiDBScan{PageRows: 100, RowsPerSec: 100, RequestsPerSec: 10}
		if tidbValidSpec(badScan) {
			t.Fatal("TiDB accepted Unix with TiDBScan")
		}
		badFilter := s
		badFilter.Filters = []Filter{{Field: strings.ToUpper(s.TimeColumn), Op: "IS NULL"}}
		if tidbValidSpec(badFilter) {
			t.Fatal("TiDB accepted Unix with second clock predicate")
		}
		for _, strategy := range []Strategy{OBPartition, OBPrimary} {
			s.Strategy = strategy
			if err := obSpec(s); err != nil {
				t.Fatalf("OB %s rejected valid Unix spec: %v", strategy, err)
			}
			badOBScan := s
			badOBScan.TiDBScan = &TiDBScan{PageRows: 100, RowsPerSec: 100, RequestsPerSec: 10}
			if obSpec(badOBScan) == nil {
				t.Fatalf("OB %s accepted Unix with TiDBScan", strategy)
			}
			badOBFilter := s
			badOBFilter.Filters = []Filter{{Field: strings.ToUpper(s.TimeColumn), Op: "IS NULL"}}
			if obSpec(badOBFilter) == nil {
				t.Fatalf("OB %s accepted Unix with second clock predicate", strategy)
			}
		}
		s = p.Spec
		s.Filters = []Filter{{Field: strings.ToUpper(s.TimeColumn), Op: "IS NULL"}}
		if validateSpec(s) == nil {
			t.Fatal("second clock predicate accepted")
		}
	}
}

func TestUnixSpecRejectsUnknownRuleAndNonpositiveBounds(t *testing.T) {
	for _, strategy := range []Strategy{MySQLTime, MySQLPrimary, OBPartition, OBPrimary, TiDBTuple} {
		spec := pageFixture().Spec
		spec.Strategy = strategy
		spec.Filters = nil
		valid := func() bool {
			if strategy == TiDBTuple {
				return tidbValidSpec(spec)
			}
			return validateSpecFor(spec, strategy) == nil
		}
		if !valid() {
			t.Fatalf("invalid baseline for %s", strategy)
		}
		spec.Target.TimeRule = "unix-nanoseconds-v1"
		if valid() {
			t.Errorf("%s accepted an unknown rule", strategy)
		}
		for _, rule := range []string{UnixSeconds, UnixMilliseconds} {
			spec.Target.TimeRule = rule
			for _, sec := range []int64{-1, 0, 1} {
				spec.CutoffUTC = time.Unix(sec, 0).UTC()
				if valid() != (sec > 0) {
					t.Errorf("%s %s invalid bound validation: %d", strategy, rule, sec)
				}
			}
		}
	}
}
