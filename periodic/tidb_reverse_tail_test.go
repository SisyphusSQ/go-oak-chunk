package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestTiDBReverseProgressTail(t *testing.T) {
	for _, v := range []TiDBPreview{{ReverseProgressTail: true}, {ReverseProgressTail: true, ExtendProgressSeek: true}} {
		if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, Spec{}, CountRequest{}, v); !errors.Is(err, ErrBudget) {
			t.Fatal("missing prerequisite", err)
		}
	}
	for _, mode := range []string{"tail", "last group", "exact cap", "over cap", "bad first plan", "wrong direction", "wrong bound", "invalid direction", "bad later plan", "wrong index", "read failed", "later read failed", "cancelled", "repeated", "low", "below", "null", "padded", "unpadded"} {
		t.Run(mode, func(t *testing.T) {
			p, hit, _ := progressFixture(t)
			hit.ordinal = 2
			cfg := p.Spec.TiDBScan
			cfg.RequestsPerSec, cfg.MaxGroups = 1000, 16
			if mode == "exact cap" {
				cfg.MaxGroups = 4
			}
			if mode == "over cap" {
				cfg.MaxGroups = 3
			}
			if mode == "last group" {
				cfg.MaxGroups = 2
			}
			p.noPad = mode == "unpadded"
			ctx, cancel := context.WithTimeout(context.Background(), 3700*time.Millisecond)
			defer cancel()
			reads, plans := 0, 0
			q := newScriptConn(t, &mysqlScript{query: func(stmt string, a []driver.NamedValue) (driver.Rows, error) {
				if len(a) < 1 || len(a) > 2 || a[0].Value != "middle" || !strings.HasSuffix(stmt, " ORDER BY `g` DESC LIMIT 1") ||
					strings.Contains(stmt, "FOR UPDATE") || !strings.Contains(stmt, " WHERE `g` > ?") {
					t.Fatal("wrong seek", stmt)
				}
				if (reads == 0) != (len(a) == 1) || len(a) == 2 && !strings.Contains(stmt, " AND `g` < ?") {
					t.Fatal("missing upper bound")
				}
				_, text, ok := strings.Cut(stmt, "MAX_EXECUTION_TIME(")
				n, _, _ := strings.Cut(text, ")")
				ms, err := strconv.Atoi(n)
				if !ok || err != nil || ms > 3700 || ms <= 0 || ms%100 != 0 {
					t.Fatal("deadline", n)
				}
				bound := "(\"middle\",+inf]"
				if len(a) == 2 {
					value := "z"
					if mode == "unpadded" {
						value = "z "
					}
					if reads == 2 {
						value = "r"
					}
					if a[1].Value != value {
						t.Fatal("unexpected upper bound")
					}
					bound = "(\"middle\"," + strconv.Quote(value) + ")"
				}
				if strings.HasPrefix(stmt, "EXPLAIN ") {
					plans++
					if mode == "cancelled" {
						cancel()
					}
					index := "table:" + p.Spec.Target.Table + ", index:by_time(g, ts)"
					order := ", keep order:true, desc, stats:pseudo"
					switch mode {
					case "wrong direction":
						order = ", keep order:true"
					case "invalid direction":
						order = ", keep order:true, descending"
					case "wrong bound":
						bound = "(\"early\",+inf]"
					case "wrong index":
						index += "x"
					case "bad first plan":
						order = ", keep order:false, desc"
					case "bad later plan":
						if reads > 0 {
							bound = "invalid"
						}
					}
					return mysqlRows("id,access object,operator info", []driver.Value{"Limit_1", "", "count:1"}, []driver.Value{"IndexRangeScan_2", index, "range:" + bound + order}), nil
				}
				reads++
				if reads != plans {
					t.Fatal("plan was not checked")
				}
				if mode == "read failed" || mode == "later read failed" && reads == 2 {
					return nil, errors.New("lost read")
				}
				if mode == "last group" || reads == 3 {
					return mysqlRows("g"), nil
				}
				var group driver.Value = "z"
				if reads == 2 && mode != "repeated" {
					group = "r"
				}
				switch mode {
				case "low":
					group = "middle "
				case "below":
					group = "a"
				case "null":
					group = nil
				case "padded", "unpadded":
					if reads == 1 {
						group = "z "
					}
				}
				return mysqlRows("g", []driver.Value{group}), nil
			}})
			l := newTiDBLimiter(cfg, 3*time.Second, nil)
			ok, err := p.reverseProgressTail(ctx, q, l, hit, 8*time.Second)
			switch mode {
			case "tail", "exact cap", "padded", "unpadded":
				if err != nil || !ok || reads != 3 || l.stats.Groups != 2 || l.stats.Requests != 6 {
					t.Fatal(ok, err, reads, l.stats)
				}
			case "last group":
				if err != nil || !ok || reads != 1 || l.stats.Groups != 0 {
					t.Fatal(ok, err, reads, l.stats)
				}
			case "wrong direction", "wrong bound", "wrong index", "invalid direction", "bad first plan":
				if err != nil || ok || reads != 0 || plans != 1 {
					t.Fatal("unsafe initial plan", ok, err, reads)
				}
			case "over cap":
				if ok || !errors.Is(err, errTiDBGroups) || reads != 2 {
					t.Fatal("group cap", ok, err, reads)
				}
			default:
				if err == nil || ok || errors.Is(err, errTiDBIndexPlan) || mode == "cancelled" && reads != 0 || mode == "bad later plan" && reads != 1 {
					t.Fatal("fault did not stop discovery", ok, err, reads)
				}
			}
		})
	}
}
