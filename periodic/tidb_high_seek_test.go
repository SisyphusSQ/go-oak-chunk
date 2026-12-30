package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestTiDBHighSeek(t *testing.T) {
	for _, mode := range []string{"higher", "same", "stale", "empty", "invalid", "range error", "fallback error", "cancel", "below", "miss", "off", "unsigned"} {
		t.Run(mode, func(t *testing.T) {
			p := dateFixture(t)
			p.Spec.TiDBScan.SampleFromHigh = true
			p.HighKey = nil
			v := TiDBPreview{HighReadTimeout: time.Second, HighKeyHint: "90000000"}
			want := "90000007"
			switch mode {
			case "same":
				want = v.HighKeyHint
			case "stale":
				want = "42"
			case "empty":
				want = ""
			case "invalid":
				v.HighKeyHint = "9 OR 1=1"
			case "off":
				v.HighKeyHint = ""
			case "unsigned":
				p.PK[0].SQLType = "bigint unsigned"
				v.HighKeyHint = "18446744073709551614"
				want = "18446744073709551615"
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			reads := 0
			var deadline time.Time
			seek := mode != "off" && mode != "miss" && mode != "invalid"
			fallback := mode == "stale" || mode == "empty" || mode == "fallback error"
			c := newScriptConn(t, &mysqlScript{observeSQL: func(op context.Context, _ string) {
				d, ok := op.Deadline()
				if !ok || time.Until(d) > v.HighReadTimeout || (!deadline.IsZero() && d.After(deadline)) {
					t.Error("renewed high read deadline")
				}
				deadline = d
			}, query: func(q string, args []driver.NamedValue) (driver.Rows, error) {
				reads++
				bounded := strings.Contains(q, " WHERE `id` >= ? ORDER BY `id` DESC LIMIT 1")
				if bounded != (reads == 1 && seek) || strings.Contains(q, "90000000") || !strings.Contains(q, "FORCE INDEX (`PRIMARY`)") {
					t.Error("unexpected high query", q)
				}
				if bounded {
					var arg any = int64(90000000)
					if mode == "unsigned" {
						arg = uint64(18446744073709551614)
					}
					if len(args) != 1 || args[0].Value != arg {
						t.Error("wrong parameter", args)
					}
					if mode == "range error" {
						return nil, errors.New("read failed")
					}
					if mode == "cancel" {
						cancel()
						return mysqlRows("id,g"), nil
					}
					if mode == "below" {
						return mysqlRows("id,g", []driver.Value{"89999999", "a"}), nil
					}
					if fallback {
						return mysqlRows("id,g"), nil
					}
				} else if len(args) > 0 {
					t.Error("unexpected arguments")
				}
				if mode == "fallback error" {
					return nil, errors.New("failed full seek")
				}
				if mode == "empty" {
					return mysqlRows("id,g"), nil
				}
				if mode == "miss" {
					if !strings.HasSuffix(q, "DESC LIMIT 8") {
						t.Error("changed cold sample")
					}
					return mysqlRows("id,ts,g", []driver.Value{want, "2025-04-30", "a"}), nil
				}
				return mysqlRows("id,g", []driver.Value{want, "a"}), nil
			}})
			l := newTiDBLimiter(p.Spec.TiDBScan, time.Second, nil)
			err := v.bounds(ctx, c, &p, l, mode != "miss", "g")
			need := 1
			if fallback {
				need++
			}
			fail := mode == "range error" || mode == "fallback error" || mode == "cancel" || mode == "below"
			if reads != need || l.stats.Requests != int64(need) || fail != (err != nil) {
				t.Fatalf("reads %d stats %+v err %v", reads, l.stats, err)
			}
			if fail || want == "" {
				if len(p.HighKey) > 0 || p.highGroup.Valid {
					t.Fatal("published invalid ceiling")
				}
			} else if len(p.HighKey) != 1 || string(p.HighKey[0]) != want || !p.highGroup.Valid || p.highGroup.String != "a" {
				t.Fatal("incorrect fresh ceiling")
			}
		})
	}
}
