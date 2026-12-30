package periodic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

// Keep the preview optimization independent of the first execution page.
// A late insert must be found even if it predates a successful probe.
func TestTiDBDateIndexFirstLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	e := TiDBEngine{CompactChecks: true}
	for _, index := range []string{"dt", "dt,k"} {
		t.Run(index, func(t *testing.T) {
			exec := func(q string) {
				t.Helper()
				if _, err := c.ExecContext(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,dt VARCHAR(32),k INT, KEY by_time(" + index + ")) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
			defer exec("DROP TABLE events")
			exec("INSERT INTO events VALUES(10,'2025-12-01 00:00:00',1),(11,'2025-12-01 00:00:00',2),(12,'2025-12-02 01:02:03',0),(13,'2026-02-01 00:00:00',0),(14,NULL,0)")
			s := groupSpec()
			cfg := s.TiDBScan
			cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
			cfg.GroupReadTimeout = 5 * time.Second
			cfg.PageRows, cfg.RequestsPerSec, cfg.FirstPageReadTimeout = 2, 1000, 5*time.Second
			normal := TiDBPreview{HighReadTimeout: 3 * time.Second, ProbeHighGroup: true, ProbeGroupDate: true, AllowDateIndex: true, ProbeFirstDate: true, FirstGroupReadTimeout: 8 * time.Second, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
			plan := func(v TiDBPreview, capRows int64) TiDBPlan {
				t.Helper()
				p, err := e.PlanWithPreview(ctx, c, s, CountRequest{Cap: capRows, Timeout: 10 * time.Second}, v)
				if err != nil || !p.UsesDateIndex() || p.Index != "by_time" || p.ScanStats.Groups != 0 {
					t.Fatal("date preview", err, p.Index, p.Fallback)
				}
				return p
			}
			probed, extended := true, false
			run := func(p TiDBPlan, rows *int64, fresh bool, fault string, resume *Cursor, statement time.Duration, want time.Duration) (Result, error) {
				t.Helper()
				writer, err := e.Acquire(ctx, c, p.Spec.Target, "lease")
				if err != nil {
					t.Fatal(err)
				}
				req := TiDBRequest{Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}, Window: Window{Unlimited: true}, Plan: p, Writer: writer, Remaining: Limits{BatchSize: 2, Rows: rows, RowsPerSec: 500, Statement: statement, Receipt: time.Second}, NextNumber: 1, UseFreshGroupReadTimeout: fresh}
				req.UseContinuedDateIndexReadTimeout = true
				req.UseProbedDateIndexReadTimeout = probed
				req.ShareGroupPreviewBudget, req.UseExtendedGroupReadTimeout = true, true
				req.UseExtendedDateIndexReadTimeout = extended
				req.UseProbedGroupReadTimeout = true
				if resume != nil {
					req.Resume, req.NextNumber, req.Confirmed = resume, resume.Number+1, resume.Confirmed
				}
				f := newTiDBFixture(t)
				f.fault = fault
				r, err := e.NewRun(ctx, c, req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				if d := r.(*tidbRun).plan.firstRead; d != want {
					t.Fatalf("first budget got %s, want %s", d, want)
				}
				if r.(*tidbRun).plan.continued != (want == 8*time.Second && p.Count.State == "at_least" && p.Count.Rows == 1) {
					t.Fatal("unexpected date continuation budget")
				}
				if got := r.(*tidbRun).plan.probeHit; got != (probed && p.probeHit && want == 8*time.Second) {
					t.Fatal("unexpected date probe allowance", got)
				}
				shared := extended && probed && want == 8*time.Second && p.probeHit && !p.previewDeadline.IsZero()
				if got := r.(*tidbRun); got.extendFirst != shared || !got.plan.previewDeadline.IsZero() != shared {
					t.Fatal("date index shared the wrong budget", shared)
				}
				return r.Run(ctx)
			}
			const ordinary = 5 * time.Second
			const extra = 8 * time.Second
			old := plan(normal, 1)
			one, zero := int64(1), int64(0)
			first, err := run(old, &one, true, "", nil, ordinary, 0)
			if err != nil || first.DurableCursor == nil || first.ConfirmedRows != 1 {
				t.Fatal("first receipt", err, first.ConfirmedRows)
			}
			cur := *first.DurableCursor
			old.ScanStats.MaxLatency = 250*time.Millisecond - 1
			if old.DateIndexHint(cur) != nil {
				t.Fatal("fast page requested probe")
			}
			old.ScanStats.MaxLatency = 250 * time.Millisecond
			v := normal
			v.ProbeDateIndex, v.FirstGroup = true, old.DateIndexHint(cur)
			if v.FirstGroup == nil || old.FirstGroupHint(cur) != nil {
				t.Fatal("missing or mixed hint")
			}
			bad := cur
			bad.Digest = "changed"
			if old.DateIndexHint(bad) != nil {
				t.Fatal("accepted wrong digest")
			}
			base, hit := plan(normal, 1), plan(v, 1)
			shared := v
			shared.ExtendFirstGroupSeek, shared.GroupDiscoveryTimeout = true, 10*time.Second
			shared.UseRemainingGroupBudget, shared.UseRemainingDateIndexBudget = true, true
			extendedHit := plan(shared, 1)
			if !extendedHit.probeHit || extendedHit.previewDeadline.IsZero() || !hit.previewDeadline.IsZero() ||
				extendedHit.Digest != hit.Digest || extendedHit.ScanStats.Requests != hit.ScanStats.Requests {
				t.Fatal("missing deadline or changed date probe")
			}
			if out, err := run(extendedHit, &zero, true, "", nil, ordinary, extra); err != nil || out.Batches != 0 {
				t.Fatal("group flags enabled the date extension", err)
			}
			extended = true
			if out, err := run(hit, &zero, true, "", nil, ordinary, extra); err != nil || out.Batches != 0 {
				t.Fatal("non-sharing preview", err)
			}
			if !hit.probeHit || base.probeHit {
				t.Fatal("missing or spurious probe evidence")
			}
			if base.firstRead != 0 || hit.firstRead != extra || hit.Digest != base.Digest || hit.Count.State != "at_least" || hit.Count.Rows != 1 || hit.ScanStats.Requests != base.ScanStats.Requests+1 {
				t.Fatal("unexpected probe", base.ScanStats, hit.ScanStats, hit.Count)
			}
			for _, reason := range []string{"shape", "target", "opt-out", "unverified", "exact"} {
				alt, h := v, *v.FirstGroup
				alt.FirstGroup = &h
				capRows := int64(1)
				switch reason {
				case "shape":
					h.shape = "changed"
				case "target":
					h.target.TableID = "different"
				case "opt-out":
					alt.ProbeDateIndex = false
				case "unverified":
					alt.VerifyISO = nil
				case "exact":
					capRows = 8
				}
				a := plan(alt, capRows)
				alt.FirstGroup = nil
				b := plan(alt, capRows)
				if a.Digest != b.Digest || a.Count.State != b.Count.State || a.Count.Rows != b.Count.Rows || a.ScanStats.Requests != b.ScanStats.Requests {
					t.Fatal("unexpected hint", reason, a.ScanStats, b.ScanStats)
				}
			}
			raw, err := json.Marshal(extendedHit)
			var restored TiDBPlan
			if err != nil || json.Unmarshal(raw, &restored) != nil || restored.firstRead != 0 || restored.probeHit || !restored.previewDeadline.IsZero() {
				t.Fatal("transient plan persisted")
			}
			for _, tc := range []struct {
				p      TiDBPlan
				fresh  bool
				resume *Cursor
				limit  time.Duration
			}{
				{restored, true, nil, ordinary}, {extendedHit, true, &cur, ordinary}, {extendedHit, true, nil, 3 * time.Second}, {extendedHit, false, nil, ordinary},
			} {
				if out, err := run(tc.p, &zero, tc.fresh, "", tc.resume, tc.limit, 0); err != nil || out.Batches != 0 {
					t.Fatal("unexpected work", err)
				}
			}
			probed = false
			if out, err := run(extendedHit, &zero, true, "", nil, ordinary, extra); err != nil || out.Batches != 0 {
				t.Fatal("opt-out", err)
			}
			probed = true
			exec("UPDATE events SET dt='2025-01-01 00:00:00' WHERE id<13")
			miss, full := plan(shared, 1), plan(normal, 1)
			plain := plan(v, 1)
			if !miss.previewDeadline.IsZero() || plain.Digest != miss.Digest || plain.ScanStats.Requests != miss.ScanStats.Requests || miss.firstRead != extra {
				t.Fatal("preview changed execution eligibility")
			}
			if miss.probeHit || full.probeHit || miss.Digest != full.Digest || miss.Count.Rows != 1 || miss.ScanStats.Requests != full.ScanStats.Requests+2 {
				t.Fatal("empty suffix discarded earlier rows", miss.ScanStats, full.ScanStats)
			}
			exec("INSERT INTO events VALUES (2,'2023-02-29 00:00:00',0),(3,'2024-01-01 00:00:00',0),(15,'2025-01-01 00:00:00',0)")
			out, err := run(extendedHit, nil, true, "", nil, ordinary, extra)
			if !errors.Is(err, ErrTiDBISODate) || out.DurableCursor != nil || out.ConfirmedRows != 0 {
				t.Fatal("invalid earlier row", err, out.ConfirmedRows)
			}
			exec("DELETE FROM events WHERE id=2")
			out, err = run(extendedHit, nil, true, "before_commit", nil, ordinary, extra)
			if err == nil || out.DurableCursor != nil || out.ConfirmedRows != 0 {
				t.Fatal("revoked", err)
			}
			out, err = run(extendedHit, nil, true, "", nil, ordinary, extra)
			if err != nil || out.ConfirmedRows != 3 || out.Reason != oak.ControlledExhausted {
				t.Fatal("full execution", err, out.ConfirmedRows, out.Reason)
			}
			var left string
			if err = c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left); err != nil || left != "13,14,15" {
				t.Fatal("cutoff, NULL or high key changed", err, left)
			}
		})
	}
}
