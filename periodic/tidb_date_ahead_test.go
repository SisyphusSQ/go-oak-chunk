package periodic

import (
	"context"
	"database/sql"
	"strconv"
	"testing"
	"time"
)

func TestTiDBDateReadAheadBoundary(t *testing.T) {
	p := dateFixture(t)
	p.Index, p.Prefix = "by_time", []string{"g", "ts"}
	p.GroupColumns = []TiDBGroupColumn{{Column: Column{Name: "g", SQLType: "varchar(32)", Collation: "utf8mb4_bin", MaxBytes: 128}}, {Column: p.Time}}
	p.HighKey = [][]byte{[]byte("9")}
	p.Spec.TiDBScan.PageRows = 4
	row := func(n int, day string) Cursor {
		v := tidbPosition{ordinal: 1, id: []byte(strconv.Itoa(n))}
		v.fields[0] = sql.NullString{String: "g", Valid: true}
		v.fields[1] = sql.NullString{String: day, Valid: true}
		return v.cursor()
	}
	const day = "2025-12-01"
	now := time.Now()
	runner := func() *tidbRun {
		quota := int64(6)
		return &tidbRun{plan: p, dateAhead: &tidbDateAhead{}, limiter: newTiDBLimiter(p.Spec.TiDBScan, time.Second, nil), mysqlRun: &mysqlRun{req: MySQLRequest{Plan: p.Plan, Binding: Binding{RunID: "unit"}, Remaining: Limits{BatchSize: 2, Rows: &quota, RowsPerSec: 4}}}}
	}
	first := []Cursor{row(8, day), row(1, day)}
	receipt := func(n, id int) Cursor {
		c := row(id, day)
		c.Number, c.Confirmed, c.Version, c.RunID, c.Digest = n, int64(2*n), p.Version, "unit", p.Digest
		return c
	}
	for _, name := range []string{"match", "expired", "pressure", "release", "partial", "short", "page cap", "read rate", "write rate", "rows", "tie broken", "partition", "run", "digest", "number", "key", "version", "time", "nil", "retry"} {
		t.Run(name, func(t *testing.T) {
			r := runner()
			r.trackDatePage(nil, first, 2, now)
			cur := receipt(1, 1)
			limit, stamp, after := 2, now, &cur
			switch name {
			case "expired":
				stamp = stamp.Add(2 * time.Second)
			case "pressure":
				r.limiter.penalty = 2
			case "release":
				r.released++
			case "partial":
				cur.Confirmed--
			case "short":
				limit--
			case "page cap":
				r.limiter.config.PageRows--
			case "read rate":
				r.limiter.config.RowsPerSec = 3
			case "write rate":
				r.req.Remaining.RowsPerSec = 3
			case "rows":
				*r.req.Remaining.Rows--
			case "tie broken":
				*r.dateAhead = tidbDateAhead{}
				r.trackDatePage(nil, []Cursor{row(8, "2025-11-01"), row(1, day)}, 2, now)
			case "partition":
				cur.Partition = "p"
			case "run":
				cur.RunID = "other"
			case "digest":
				cur.Digest += "x"
			case "number":
				cur.Number++
			case "key":
				cur.Key[5][0] = '2'
			case "version":
				cur.Version += "x"
			case "time":
				cur.TimeUTC = now
			case "nil":
				after = nil
			case "retry":
				r.dateReadSize(after, limit, stamp)
			}
			want := limit
			if name == "match" {
				want = 4
			}
			if n, page := r.dateReadSize(after, limit, stamp); n != want || len(page) != 0 {
				t.Fatalf("read %d want %d (%d buffered)", n, want, len(page))
			}
		})
	}
	for _, name := range []string{"match", "partial", "next day", "lower moved", "expiry", "backoff", "guard release", "lost receipt", "short tail", "not enough rows", "changed handle", "changed group", "other ordinal", "retry", "canceled"} {
		t.Run("tail/"+name, func(t *testing.T) {
			r := runner()
			page := []Cursor{row(7, day), row(2, day), row(6, day), row(3, day)}
			prev, cur := receipt(1, 1), receipt(2, 2)
			stamp := now
			switch name {
			case "next day":
				page[3] = row(3, "2025-12-02")
			case "lower moved":
				prev.Key = row(1, "2025-11-01").Key
			case "changed group":
				page[3].Key[1][1] = 'b'
			case "other ordinal":
				page[3].Key[0] = []byte("row/2")
			case "short tail":
				page = page[:3]
			}
			r.trackDatePage(&prev, page, 2, now)
			switch name {
			case "partial":
				cur.Confirmed--
			case "lost receipt":
				cur = prev
			case "expiry":
				stamp = now.Add(2 * time.Second)
			case "backoff":
				r.limiter.penalty = 2
			case "guard release":
				r.released++
			case "not enough rows":
				*r.req.Remaining.Rows--
			case "changed handle":
				cur.Key[5][0] = '3'
			case "retry":
				r.dateReadSize(&cur, 2, stamp)
			case "canceled":
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if got, err := r.orderedGroupPage(ctx, r.plan, tidbPosition{}, &cur, 2); err != context.Canceled || len(got) != 0 {
					t.Fatal("canceled selection served buffered keys", err)
				}
				return
			}
			n, tail := r.dateReadSize(&cur, 2, stamp)
			if name == "match" {
				if n != 2 || len(tail) != 2 || string(tail[0].Key[5]) != "6" || string(tail[1].Key[5]) != "3" {
					t.Fatal("wrong tail", n, len(tail))
				}
			} else if len(tail) != 0 {
				t.Fatal("stale tail")
			}
			if _, again := r.dateReadSize(&cur, 2, stamp); len(again) != 0 {
				t.Fatal("repeated tail")
			}
		})
	}
}
