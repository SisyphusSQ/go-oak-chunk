package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestTiDBSampleCompletion(t *testing.T) {
	for _, mode := range []string{"combined", "separate", "hit", "empty", "bad date", "read error", "verify error", "store error", "canceled", "group error", "no verifier"} {
		t.Run(mode, func(t *testing.T) {
			f := newGroupedFixture(t)
			s := f.spec
			s.TiDBScan.SampleFromHigh = true
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var samples, verified, saved, groups int
			refusal := errors.New("evidence rejected")
			c := newScriptConn(t, &mysqlScript{query: func(q string, args []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(q, " AS sample") {
					samples++
					return mysqlRows("ts", []driver.Value{"2024-02-29"}), nil
				}
				if strings.HasSuffix(q, " DESC LIMIT 8") {
					samples++
					switch mode {
					case "empty":
						return mysqlRows("id,ts"), nil
					case "read error":
						return nil, errors.New("read failed")
					case "bad date":
						return mysqlRows("id,ts", []driver.Value{"9", nil}, []driver.Value{"8", "2025-02-29"}), nil
					}
					return mysqlRows("id,ts", []driver.Value{"9", "2024-02-29"}), nil
				}
				if q == tidbGroupSQL {
					groups++
					if mode != "hit" && saved != 1 {
						t.Fatal("discovery before sample completion")
					}
					if mode == "group error" {
						return nil, errors.New("catalog read failed")
					}
				}
				return f.query(q, args)
			}})
			opts := TiDBPreview{HighReadTimeout: time.Second,
				VerifyISO: func(ctx context.Context, x TiDBISOCheck) (bool, error) {
					verified++
					if x.Target.TableID != "31" || x.ConnectionID != 13 || x.Time.Name != "ts" {
						t.Fatal("wrong identity")
					}
					if mode == "verify error" {
						return false, refusal
					}
					return mode == "hit", nil
				},
				AfterISOSample: func(op context.Context) error {
					if d, ok := op.Deadline(); !ok || time.Until(d) > 2*time.Second || op.Err() != nil || verified != 1 || samples != 1 || groups != 0 {
						t.Fatal("unverified or out-of-budget callback")
					}
					saved++
					if mode == "store error" {
						return refusal
					}
					if mode == "canceled" {
						cancel()
					}
					return nil
				},
			}
			if mode == "separate" {
				opts.HighReadTimeout = 0
			}
			if mode == "no verifier" {
				opts.VerifyISO = nil
			}
			p, err := (TiDBEngine{}).PlanWithPreview(ctx, c, s, CountRequest{Cap: 1, Timeout: 2 * time.Second}, opts)
			if f.writes != 0 || samples > 1 || verified > 1 || saved > 1 {
				t.Fatal("unexpected work", f.writes, samples, verified, saved)
			}
			switch mode {
			case "combined", "separate", "hit", "empty":
				want := 1
				if mode == "hit" {
					want = 0
				}
				if err != nil || p.Digest == "" || samples != want || saved != want || verified != 1 {
					t.Fatal(err, samples, saved)
				}
				return
			case "verify error", "no verifier":
				if saved != 0 || samples != 0 || groups != 0 {
					t.Fatal("unverified sample")
				}
			case "read error", "bad date":
				if saved != 0 || samples != 1 || groups != 0 {
					t.Fatal("failed read reported")
				}
			case "store error", "canceled":
				if saved != 1 || groups != 0 || mode == "store error" && !errors.Is(err, refusal) || mode == "canceled" && !errors.Is(err, context.Canceled) {
					t.Fatal("ignored refusal", err)
				}
			case "group error":
				if saved != 1 || groups != 1 {
					t.Fatal("successful sample lost")
				}
			}
			if err == nil || p.Digest != "" {
				t.Fatal("invalid plan accepted", err)
			}
		})
	}
}
