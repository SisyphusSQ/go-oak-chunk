package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

func TestTiDBPreviewSQL(t *testing.T) {
	for _, mode := range []string{"hit", "miss", "read error", "late invalid", "high empty", "fallback", "oom", "identity", "wrong pk", "bad ceiling", "early cancellation", "plain hit", "plain miss"} {
		t.Run(mode, func(t *testing.T) {
			f := newGroupedFixture(t)
			spec := f.spec
			spec.TiDBScan.SampleFromHigh = true
			spec.TiDBScan.GroupReadTimeout = 5 * time.Second
			plain := strings.HasPrefix(mode, "plain")
			if plain {
				spec.TiDBScan = nil
				spec.Filters = []Filter{{Field: "tag", Op: "=", ValueType: "integer", Values: []string{"42"}}}
			}
			var identity, physical, probe, high, sample, combined, checks int
			c := newScriptConn(t, &mysqlScript{observeSQL: func(op context.Context, q string) {
				if strings.HasPrefix(q, "SELECT") && (strings.HasSuffix(q, " DESC LIMIT 8") || strings.HasSuffix(q, " DESC LIMIT 1") || strings.HasSuffix(q, "ORDER BY `group_key` LIMIT 1")) {
					deadline, ok := op.Deadline()
					if !ok || time.Until(deadline) > time.Second {
						t.Fatal("escaped parent budget")
					}
				}
			}, query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.HasPrefix(q, tidbIdentitySQL+","):
					identity++
					if mode == "fallback" && strings.Contains(q, "@@global.") {
						return nil, &mysql.MySQLError{Number: 1193}
					}
					zone := "+00:00"
					oom := "cancel"
					if mode == "oom" {
						oom = "LOG"
					}
					if mode == "identity" {
						zone = "+03:00"
					}
					return mysqlRows("cluster,user,schema,conn,zone,version,auto,quota,oom", []driver.Value{TiDBClusterIdentity, "test@%", "app", int64(13), zone, f.version, int64(1), int64(100 << 20), oom}), nil
				case q == tidbPhysicalSQL:
					physical++
					if mode == "fallback" {
						return nil, &mysql.MySQLError{Number: 1054}
					}
					if mode == "wrong pk" {
						return mysqlRows("engine,pk,id", []driver.Value{"InnoDB", "INVALID", int64(31)}), nil
					}
				case strings.Contains(q, "TIDB_ROW_ID_SHARDING_INFO"):
					physical++
					return mysqlRows("engine,pk,id", []driver.Value{"InnoDB", "NOT_SHARDED(PK_IS_HANDLE)", int64(31)}), nil
				case strings.Contains(q, "AS sample"):
					sample++
				case strings.HasSuffix(q, " DESC LIMIT 8"):
					if !strings.Contains(q, "MAX_EXECUTION_TIME(8000)") || !strings.Contains(q, "`id`, `ts`") {
						t.Fatal(q)
					}
					combined++
					if mode == "high empty" {
						return mysqlRows("id,ts"), nil
					}
					date := "2024-02-29"
					if mode == "late invalid" {
						date = "2025-02-29"
					}
					id := "9"
					if mode == "bad ceiling" {
						id = "invalid"
					}
					return mysqlRows("id,ts", []driver.Value{id, nil}, []driver.Value{"8", date}), nil
				case strings.HasSuffix(q, " DESC LIMIT 1"):
					high++
					if !strings.Contains(q, "MAX_EXECUTION_TIME(8000)") {
						t.Fatal(q)
					}
				case strings.HasPrefix(q, "SELECT") && strings.HasSuffix(q, "ORDER BY `group_key` LIMIT 1"):
					probe++
					if !strings.Contains(q, "MAX_EXECUTION_TIME(5000)") {
						t.Fatal(q)
					}
				}
				return f.query(q, a)
			}})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			refusal := errors.New("evidence unavailable")
			preview := TiDBPreview{HighReadTimeout: 8 * time.Second, VerifyISO: func(ctx context.Context, x TiDBISOCheck) (bool, error) {
				checks++
				if x.Target.TableID != "31" || x.Target.AccountDigest == "" || x.ConnectionID != 13 || x.Time.Name != "ts" || len(x.Primary) != 1 || x.Shape == "" || x.FilterDigest == "" {
					t.Fatal("missing evidence dimensions")
				}
				x.Primary[0].Name = "modified"
				if mode == "early cancellation" {
					cancel()
				}
				if mode == "read error" {
					return true, refusal
				}
				return strings.HasSuffix(mode, "hit"), nil
			}}
			p, err := (TiDBEngine{CompactChecks: true}).PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: time.Second}, preview)
			switch mode {
			case "read error", "early cancellation":
				if err == nil || checks != 1 || sample+combined+high != 0 || mode == "read error" && !errors.Is(err, refusal) {
					t.Fatal(err)
				}
				return
			case "oom", "identity", "wrong pk":
				if err == nil || checks != 0 {
					t.Fatal(err)
				}
				return
			case "late invalid", "bad ceiling":
				if err == nil || p.HighKey != nil || p.Digest != "" || mode == "late invalid" && !errors.Is(err, ErrTiDBISODate) {
					t.Fatal(err)
				}
				return
			}
			if err != nil || checks != 1 || p.PK[0].Name != "id" {
				t.Fatal("plan", err)
			}
			want := 1
			if mode == "fallback" {
				want = 2
			}
			if identity != want || physical != want {
				t.Fatal("identity statements", identity, physical)
			}
			if mode == "high empty" {
				if p.HighKey != nil || p.Count.State != "exact" || p.Count.Rows != 0 || probe > 0 || combined != 1 {
					t.Fatal("false empty proof")
				}
				return
			}
			if len(p.HighKey) != 1 || string(p.HighKey[0]) != "9" || p.Digest == "" || (!plain && probe == 0) {
				t.Fatal("high key or probe", probe)
			}
			if strings.HasSuffix(mode, "hit") {
				if high != 1 || sample+combined != 0 {
					t.Fatal("sampled a hit")
				}
			} else if plain {
				if sample != 1 || high != 1 || combined != 0 {
					t.Fatal("plain miss")
				}
			} else if combined != 1 || sample+high != 0 {
				t.Fatal("duplicate bounds")
			}
		})
	}
}

func TestTiDBPreviewBudget(t *testing.T) {
	for _, v := range []TiDBPreview{{PrefixRows: -1}, {PrefixRows: 5001}, {HighReadTimeout: time.Nanosecond}, {HighReadTimeout: 9 * time.Second}, {HighReadTimeout: -1}} {
		if _, err := (TiDBEngine{}).PlanWithPreview(context.Background(), nil, Spec{}, CountRequest{}, v); !errors.Is(err, ErrBudget) {
			t.Fatal(v, err)
		}
	}
	for _, d := range []time.Duration{-1, time.Nanosecond, 5001 * time.Millisecond} {
		cfg := groupSpec().TiDBScan
		cfg.GroupReadTimeout = d
		if cfg.valid() {
			t.Fatal("invalid group timeout", d)
		}
	}
}

func TestTiDBCompactWriteFences(t *testing.T) {
	for _, fault := range []string{"", "rebuild", "foreign", "drift", "invalid_lock", "registration", "lease", "before_commit", "receipt"} {
		t.Run(fault, func(t *testing.T) {
			f := newGroupedFixture(t)
			if err := f.preview(); err != nil {
				t.Fatal(err)
			}
			f.fault = fault
			var identities, physical, underLock int
			err := f.conn.Raw(func(raw any) error {
				conn := raw.(*mysqlScript)
				orig := conn.query
				conn.query = func(q string, a []driver.NamedValue) (driver.Rows, error) {
					if q == tidbIdentitySQL+",@@global.tidb_mem_oom_action" {
						identities++
						return mysqlRows("cluster,user,schema,conn,zone,version,auto,quota,oom", []driver.Value{TiDBClusterIdentity, "test@%", "app", int64(13), "+00:00", f.version, int64(1), int64(100 << 20), "cancel"}), nil
					}
					if q == tidbPhysicalSQL {
						physical++
						if f.trx {
							underLock++
						}
						if f.prepared > 0 && fault == "rebuild" {
							return mysqlRows("engine,pk,id", []driver.Value{"InnoDB", "CLUSTERED", int64(32)}), nil
						}
					}
					return orig(q, a)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			r, err := (TiDBEngine{CompactChecks: true}).NewRun(ctx, f.conn, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			out, err := r.Run(ctx)
			// Recheck must run outside FOR UPDATE row locks (underLock == 0) while
			// still running once in NewRun and once before the first batch write.
			if identities != physical || physical < 2 || underLock != 0 {
				t.Fatalf("session=%d physical=%d transaction=%d", identities, physical, underLock)
			}
			switch fault {
			case "":
				if err != nil || out.ConfirmedRows != 1 || f.writes != 1 || f.commits != 1 {
					t.Fatal(out, err)
				}
			case "receipt":
				if !errors.Is(err, ErrReceipt) || out.DurableCursor != nil || f.writes != 1 || f.commits != 1 || out.Effect != Committed {
					t.Fatal(out, err)
				}
			default:
				if err == nil || out.DurableCursor != nil || f.commits != 0 || f.receipts != 0 || f.writes > 0 && fault != "before_commit" {
					t.Fatal(out, err)
				}
			}
		})
	}
}
