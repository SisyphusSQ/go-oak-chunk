package periodic

import (
	"context"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestTiDBDateReadAheadLocal(t *testing.T) {
	c, db := isolatedTiDB(t)
	ctx := context.Background()
	e := TiDBEngine{CompactChecks: true}
	exec := func(s string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	for _, idx := range []string{"dt,x", "g,dt,x"} {
		t.Run(idx, func(t *testing.T) {
			exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(16),dt VARCHAR(32),x INT, KEY by_time(" + idx + ")) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
			defer exec("DROP TABLE events")
			spec := groupSpec()
			cfg := spec.TiDBScan
			cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
			cfg.FirstPageReadTimeout, cfg.GroupReadTimeout = 5*time.Second, 5*time.Second
			cfg.RequestsPerSec = 1000
			preview := TiDBPreview{HighReadTimeout: 3 * time.Second, ProbeHighGroup: true, ProbeGroupDate: true, AllowDateIndex: true, ProbeDateIndex: true, ProbeFirstDate: true, FirstGroupReadTimeout: 8 * time.Second, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
			type sample struct {
				out      Result
				err      error
				scan     TiDBScanStats
				receipts int
			}
			run := func(enable bool, fault string) sample {
				t.Helper()
				runCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				exec("TRUNCATE TABLE events")
				// A suffix determines the tie order. Handles need not increase.
				exec("INSERT INTO events VALUES (9,'a','2025-12-01',1),(1,'a','2025-12-01',2),(8,'a','2025-12-01',3),(2,'a','2025-12-01',4),(7,'a','2025-12-01',5),(3,'a','2025-12-01',6),(6,'a','2025-12-01',7),(4,'a','2025-12-01',8),(5,'a','2025-12-01',9),(10,'a','2025-12-01',10),(11,'a','2026-01-02',11),(12,'a',NULL,12)")
				p, err := e.PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: 10 * time.Second}, preview)
				if err != nil || p.Index != "by_time" || !p.datePrefix() || p.UsesDateIndex() != (idx == "dt,x") || p.Count.State != "at_least" {
					t.Fatal("preview", err, p.Index, p.Count)
				}
				w, err := e.Acquire(ctx, c, p.Spec.Target, "local")
				if err != nil {
					t.Fatal(err)
				}
				req := TiDBRequest{Plan: p, Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}, Writer: w, NextNumber: 1, Window: Window{Unlimited: true},
					Remaining:                Limits{BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: 10 * time.Second},
					UseFreshGroupReadTimeout: true, UseContinuedDateIndexReadTimeout: true, UseContinuedGroupReadTimeout: true}
				req.UseDateReadAhead = enable
				req.CombineDateChecks = enable
				f := newTiDBFixture(t)
				var s sample
				f.hooks.OnScan = func(stats TiDBScanStats) { s.scan = stats }
				ack := f.hooks.AfterCommit
				f.hooks.AfterCommit = func(op context.Context, b Receipt) error {
					if b.AffectedRows > 2 || b.Batch.Limit != 2 || b.Number != f.receipts+1 {
						t.Fatalf("oversized or reordered receipt %d", b.Number)
					}
					if b.Number == 2 {
						switch fault {
						case "receipt":
							f.fault = "receipt"
						case "revoke":
							f.fault = "lease"
						case "stop":
							cancel()
						case "shape":
							exec("ALTER TABLE events MODIFY COLUMN dt VARCHAR(40)")
						case "replace":
							exec("RENAME TABLE events TO previous_events")
							exec("CREATE TABLE events LIKE previous_events")
							exec("INSERT INTO events SELECT * FROM previous_events")
							exec("DROP TABLE previous_events")
						case "future", "invalid":
							date := "2026-02-01"
							if fault == "invalid" {
								date = "2025-02-30"
							}
							if _, err := db.ExecContext(op, "UPDATE test.events SET dt=? WHERE id=7", date); err != nil {
								return err
							}
						}
					}
					return ack(op, b)
				}
				runner, err := e.NewRun(ctx, c, req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				s.out, s.err = runner.Run(runCtx)
				s.receipts = f.receipts
				return s
			}
			count := func(want string) {
				t.Helper()
				var got string
				if err := c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&got); err != nil || got != want {
					t.Fatalf("unexpected remaining rows %q, %v", got, err)
				}
			}
			base := run(false, "")
			count("11,12")
			fast := run(true, "")
			count("11,12")
			for _, x := range []sample{base, fast} {
				if x.err != nil || x.out.Reason != oak.ControlledExhausted || x.out.ConfirmedRows != 10 || x.out.DurableCursor == nil || x.out.DurableCursor.Confirmed != 10 || x.receipts != x.out.Batches || x.out.Batches != base.out.Batches {
					t.Fatal("completion", x.out.Reason, x.err, x.out.ConfirmedRows, x.receipts)
				}
			}
			if fast.scan.Requests+4 != base.scan.Requests || fast.scan.Rows != base.scan.Rows {
				t.Fatalf("expected two fewer ordered pages with the same rows, baseline=%+v enabled=%+v", base.scan, fast.scan)
			}
			for _, fault := range []string{"receipt", "revoke", "future", "invalid", "stop", "replace", "shape"} {
				x := run(true, fault)
				switch fault {
				case "receipt":
					if !errors.Is(x.err, ErrReceipt) || x.receipts != 2 || x.out.ConfirmedRows != 2 || x.out.CommittedRows != 4 {
						t.Fatal("receipt", x.err, x.out.ConfirmedRows)
					}
				case "revoke", "invalid", "stop", "shape", "replace":
					if x.err == nil || x.receipts != 2 || x.out.ConfirmedRows != 4 || x.out.CommittedRows != 4 || x.out.Effect == Unknown {
						t.Fatal("expected rejection", fault, x.err, x.receipts)
					}
					if fault == "invalid" && !errors.Is(x.err, ErrTiDBISODate) || fault == "revoke" && !errors.Is(x.err, ErrBeforeStatement) {
						t.Fatal("wrong rejection", fault, x.err)
					}
				case "future":
					if x.err != nil || x.out.ConfirmedRows != 9 {
						t.Fatal("changed date", x.err, x.out.ConfirmedRows)
					}
					count("7,11,12")
					continue
				}
				count("3,4,5,6,7,10,11,12")
			}
		})
	}
}
