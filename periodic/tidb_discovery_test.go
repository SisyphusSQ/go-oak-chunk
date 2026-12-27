package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestTiDBDiscoveryBudget(t *testing.T) {
	for _, mode := range []string{"shared", "earlier caller", "earlier count", "canceled", "group overflow", "shorter", "probe failure"} {
		t.Run(mode, func(t *testing.T) {
			f := newGroupedFixture(t)
			s := f.spec
			s.TiDBScan.GroupReadTimeout = 5 * time.Second
			s.TiDBScan.AllowPrimary = false
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			count := CountRequest{Cap: 1, Timeout: 10 * time.Second}
			opts := TiDBPreview{GroupDiscoveryTimeout: 10 * time.Second}
			limit := s.TiDBScan.GroupReadTimeout
			switch mode {
			case "earlier caller":
				short, done := context.WithTimeout(ctx, 2*time.Second)
				defer done()
				ctx, limit = short, 2*time.Second
			case "earlier count":
				count.Timeout = 2 * time.Second
				limit = count.Timeout
			case "shorter":
				opts.GroupDiscoveryTimeout = time.Second
				limit = opts.GroupDiscoveryTimeout
			case "group overflow":
				s.TiDBScan.MaxGroups = 1
			}
			probes, explains := 0, 0
			var prior time.Time
			const seek = "ORDER BY `group_key` LIMIT 1"
			c := newScriptConn(t, &mysqlScript{
				observeSQL: func(op context.Context, q string) {
					if !strings.HasSuffix(q, seek) {
						return
					}
					until, ok := op.Deadline()
					if !ok || time.Until(until) > limit || !strings.Contains(q, "MAX_EXECUTION_TIME(5000)") {
						t.Fatal("group request exceeded its limit")
					}
					if strings.HasPrefix(q, "EXPLAIN ") {
						explains++
						if time.Until(until) > 3*time.Second {
							t.Fatal("EXPLAIN limit")
						}
						return
					}
					probes++
					// Both seeks retain a full per-request allowance when a
					// longer discovery budget is available.
					if mode == "shared" && !until.After(prior) {
						t.Fatal("lost per-request allowance")
					}
					prior = until
					if mode == "canceled" {
						cancel()
					}
				},
				query: func(q string, args []driver.NamedValue) (driver.Rows, error) {
					if strings.HasPrefix(q, "SELECT") && strings.HasSuffix(q, seek) {
						if mode == "probe failure" {
							return nil, errors.New("seek failed")
						}
						if mode == "group overflow" && probes == 2 {
							return mysqlRows("group", []driver.Value{"a"}), nil
						}
					}
					return f.query(q, args)
				},
			})
			p, err := (TiDBEngine{}).PlanWithPreview(ctx, c, s, count, opts)
			if mode == "canceled" || mode == "group overflow" || mode == "probe failure" {
				if err == nil || p.Digest != "" || p.Count.State != "unavailable" || f.groupedPages != 0 || f.writes != 0 {
					t.Fatal("partial discovery cannot bind", p.Count, err)
				}
				if mode == "canceled" && (!errors.Is(err, context.Canceled) || probes != 1) {
					t.Fatal(err, probes)
				}
				return
			}
			if err != nil || p.Index != "idx_g" || probes != 2 || explains != probes || p.Count.Rows != 1 || p.Count.State != "at_least" || p.Spec.TiDBScan.ProbeTimeout != 5*time.Second {
				t.Fatal("plan", err, p.Count, probes, explains)
			}
			if mode == "shared" {
				original, err := (TiDBEngine{}).Plan(ctx, f.conn, s, count)
				if err != nil || original.Digest != p.Digest || original.ScanStats.Requests != p.ScanStats.Requests {
					t.Fatal("discovery changed the plan or request count", err)
				}
			}
		})
	}
}

func TestTiDBInvalidDiscoveryBudget(t *testing.T) {
	s := groupSpec()
	deny := func(d time.Duration) {
		t.Helper()
		if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, s, CountRequest{Cap: 1, Timeout: 10 * time.Second}, TiDBPreview{GroupDiscoveryTimeout: d}); !errors.Is(err, ErrBudget) {
			t.Fatal("unexpected discovery budget", d, err)
		}
	}
	for _, d := range []time.Duration{-time.Millisecond, time.Nanosecond, 10*time.Second + time.Millisecond} {
		deny(d)
	}
	s.TiDBScan.ProbeTimeout = time.Second
	deny(10 * time.Second)
	s.TiDBScan.ProbeTimeout = 5 * time.Second
	s.TiDBScan.GroupIndex = ""
	deny(10 * time.Second)
	s.TiDBScan = nil
	deny(10 * time.Second)
}
