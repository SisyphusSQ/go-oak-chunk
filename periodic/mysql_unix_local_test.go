//go:build goc_mysql_local && (darwin || linux)

package periodic

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

func TestUnixLocal(t *testing.T) {
	s := startLocal(t)
	ctx := context.Background()
	localExec(t, s.admin, "SET time_zone='+08:00'")
	for _, tc := range []struct {
		name, rule string
		primary    bool
	}{
		{"second_idx", UnixSeconds, false}, {"millis_idx", UnixMilliseconds, false}, {"second_pk", UnixSeconds, true}, {"millis_pk", UnixMilliseconds, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := s.table(t, tc.name, "BIGINT")
			spec.Target.TimeRule = tc.rule
			table := quoted(tc.name)
			localExec(t, s.admin, "ALTER TABLE "+table+" MODIFY ts BIGINT NULL")
			if tc.primary {
				spec.Strategy = MySQLPrimary
				localExec(t, s.admin, "ALTER TABLE "+table+" DROP INDEX idx_ts")
			}
			n := spec.unixCutoff()
			localExec(t, s.admin, "INSERT INTO "+table+" (id,tenant,ts) VALUES(1,7,0),(2,7,-1),(3,7,NULL),(4,7,?),(5,7,?),(6,7,?),(7,7,?),(8,7,?),(9,8,1)", n, n+1, n-1, n-1, n-1)
			plan := func(spec Spec) (Plan, error) {
				c := CountRequest{Cap: 10, Timeout: 5 * time.Second}
				if tc.primary {
					return (PrimaryEngine{}).Plan(ctx, s.admin, spec, c)
				}
				return (MySQLEngine{}).Plan(ctx, s.admin, spec, c)
			}
			p, err := plan(spec)
			if err != nil || p.Count.Rows != 3 {
				t.Fatal(p.Count, err)
			}
			other := spec
			other.Target.TimeRule = UnixSeconds
			if tc.rule == UnixSeconds {
				other.Target.TimeRule = UnixMilliseconds
			}
			alt, err := plan(other)
			if err != nil || alt.Digest == p.Digest {
				t.Fatal("missing unit binding", err)
			}
			old := spec
			old.Target.TimeRule = Beijing
			if _, err := plan(old); err == nil {
				t.Fatal("legacy rule on bigint")
			}
			c, req := s.writer(t, p)
			var events localEvents
			*req.Remaining.Rows = 2
			run := func(c *sql.Conn, req MySQLRequest, prior *PrimaryCursor) (Result, *PrimaryCursor) {
				var saved PrimaryCursor
				var runner Runner
				var err error
				if tc.primary {
					h := PrimaryHooks{MySQLHooks: events.hooks(), Save: func(_ context.Context, e PrimaryEvent) error { saved = e.Cursor; return nil }}
					ack := h.AfterCommit
					h.AfterCommit = func(ctx context.Context, r Receipt) error {
						e, ok := PrimaryProgress(ctx)
						if !ok {
							t.Fatal("missing receipt")
						}
						saved = e.Cursor
						return ack(ctx, r)
					}
					runner, err = (PrimaryEngine{}).NewRun(ctx, c, PrimaryRequest{MySQLRequest: req, Checkpoint: prior, Scan: PrimaryLimits{Span: 10, Rows: 100, Duration: time.Minute}}, h)
				} else {
					runner, err = (MySQLEngine{}).NewRun(ctx, c, req, events.hooks())
				}
				if err != nil {
					t.Fatal(err)
				}
				out, err := runner.Run(ctx)
				if err != nil {
					t.Fatal(out, err)
				}
				return out, &saved
			}
			first, cp := run(c, req, nil)
			if first.ConfirmedRows != 2 {
				t.Fatal(first)
			}
			req.Confirmed = first.ConfirmedRows
			req.NextNumber = first.Batches + 1
			if !tc.primary {
				req.Resume = recoveryRoundTrip(t, first.DurableCursor)
				if req.Resume.Version != MySQLUnixVersion || req.Resume.TimeRule != tc.rule {
					t.Fatal(req.Resume)
				}
				bad := *req.Resume
				bad.TimeRule = other.Target.TimeRule
				changed := req
				changed.Resume = &bad
				if _, err := (MySQLEngine{}).NewRun(ctx, c, changed, events.hooks()); err == nil {
					t.Fatal("wrong unit resumed")
				}
			}
			second, _ := run(c, req, recoveryRoundTrip(t, cp))
			if second.ConfirmedRows != 3 || localInt(t, s.admin, "SELECT COUNT(*) FROM "+table+" WHERE id IN(1,2,3,4,5,9)") != 6 {
				t.Fatal(second)
			}
			if err := (MySQLEngine{}).Release(ctx, c, req.Writer); err != nil {
				t.Fatal(err)
			}
			localExec(t, s.admin, "ALTER TABLE "+table+" MODIFY ts DECIMAL(20,0) NULL")
			if _, err := (MySQLEngine{}).Acquire(ctx, c, p.Spec.Target, req.Writer.LockName); err == nil {
				t.Fatal("prior identity accepted after rebuild")
			}
			if _, err := plan(spec); err == nil {
				t.Fatal("DECIMAL accepted")
			}
		})
	}
}
