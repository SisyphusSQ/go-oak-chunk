package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	mysql "github.com/go-sql-driver/mysql"
)

func TestTiDBDateGuardChecks(t *testing.T) {
	for _, fault := range []string{"ok", "changed table", "pk", "revoked", "cascade", "trigger", "order drift", "order null", "order error", "index drift", "identity", "session quota", "session timezone", "session commit", "session oom", "session user",
		"engine", "physical null", "visibility null", "foreign key null", "trigger null", "read error", "legacy", "legacy revoked", "legacy error", "legacy sharding"} {
		t.Run(fault, func(t *testing.T) {
			ctx := context.Background()
			f := newGroupedFixture(t)
			if err := f.preview(); err != nil {
				t.Fatal(err)
			}
			e := TiDBEngine{CompactChecks: true}
			var checked bool
			var calls, combined int
			if err := f.conn.Raw(func(raw any) error {
				c := raw.(*mysqlScript)
				orig := c.query
				c.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
					calls++
					switch q {
					case tidbIdentitySQL + ",@@global.tidb_mem_oom_action":
						conn := int64(13)
						if checked && fault == "identity" {
							conn++
						}
						row := []driver.Value{TiDBClusterIdentity, "test@%", "app", conn, "+00:00", f.version, int64(1), int64(100 << 20), "cancel"}
						if checked {
							switch fault {
							case "session quota":
								row[7] = int64(200 << 20)
							case "session timezone":
								row[4] = "-05:00"
							case "session commit":
								row[6] = int64(0)
							case "session oom":
								row[8] = "log"
							case "session user":
								row[1] = "other@%"
							}
						}
						return mysqlRows("cluster,user,schema,conn,zone,version,auto,quota,oom", row), nil
					case "SELECT " + tidbDateOrdering:
						return mysqlRows("ord", []driver.Value{int64(1)}), nil
					case tidbDateCatalogSQL, strings.Replace(tidbDateCatalogSQL, "TIDB_PK_TYPE", "TIDB_ROW_ID_SHARDING_INFO", 1):
						if !checked {
							t.Fatal("combined query selected by default")
						}
						combined++
						want := []string{"'test'@'%'", "events", "app", "app", "events", "app", "events"}
						if len(args) != len(want) {
							t.Fatal("parameter count")
						}
						for i, v := range want {
							if args[i].Value != v {
								t.Fatal("bound parameter", i)
							}
						}
						row := []driver.Value{"InnoDB", "CLUSTERED", int64(31), int64(1), int64(0), int64(0), int64(1)}
						if strings.HasPrefix(fault, "legacy") {
							if q == tidbDateCatalogSQL {
								return nil, &mysql.MySQLError{Number: 1054}
							}
							row[1] = "NOT_SHARDED(PK_IS_HANDLE)"
						}
						switch fault {
						case "engine":
							row[0] = "other"
						case "physical null":
							row[2] = nil
						case "visibility null":
							row[3] = nil
						case "foreign key null":
							row[4] = nil
						case "trigger null":
							row[5] = nil
						case "changed table":
							row[2] = int64(32)
						case "pk":
							row[1] = "NONCLUSTERED"
						case "revoked", "legacy revoked":
							row[3] = int64(0)
						case "legacy sharding":
							row[1] = "unknown"
						case "cascade":
							row[4] = int64(1)
						case "trigger":
							row[5] = int64(1)
						case "order drift":
							row[6] = int64(2)
						case "order null":
							row[6] = nil
						case "order error":
							row[6] = int64(0)
						case "read error", "legacy error":
							return nil, errors.New("unavailable")
						}
						return mysqlRows("engine,pk,id,visible,fk,trigger,ord", row), nil
					}
					return orig(q, args)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			writer := f.req.Writer
			check, err := e.writer(ctx, f.conn, writer, false)
			if err != nil {
				t.Fatal(err)
			}
			spec := f.req.Plan.Spec
			spec.TiDBScan.GroupDatePrefix = true
			base, err := e.shape(ctx, f.conn, spec, check)
			if err != nil {
				t.Fatal(err)
			}
			p := TiDBPlan{Plan: base}
			p.HighKey, p.Count = f.req.Plan.HighKey, f.req.Plan.Count
			if ok, err := tidbGroupMetadata(ctx, f.conn, &p, "idx_g", false); !ok || err != nil {
				t.Fatal("date metadata", err)
			}
			p.Digest, err = p.digest()
			if err != nil {
				t.Fatal(err)
			}
			calls = 0
			before, err := e.recheck(ctx, f.conn, writer, p)
			if err != nil || calls != 6 {
				t.Fatalf("baseline reads %d: %v", calls, err)
			}
			checked, calls = true, 0
			if fault == "index drift" {
				f.fault = "replaced"
			}
			after, err := e.checkPlan(ctx, f.conn, writer, p, true)
			if fault == "ok" || fault == "legacy" {
				if err != nil || before.Digest != after.Digest || calls != 3+combined {
					t.Fatalf("guard reads %d: %v", calls, err)
				}
			} else if err == nil {
				t.Fatal("accepted drift")
			}
			expected := 1
			if strings.HasPrefix(fault, "session ") {
				expected = 0
			}
			if strings.HasPrefix(fault, "legacy") {
				expected++
			}
			if combined != expected {
				t.Fatalf("catalog calls %d", combined)
			}
		})
	}
}
