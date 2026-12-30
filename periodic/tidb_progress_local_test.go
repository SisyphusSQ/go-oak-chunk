package periodic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestTiDBProgressLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	ddl := "CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32), dt VARCHAR(32), x INT, KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	exec(ddl)
	defer exec("DROP TABLE events")
	exec("INSERT INTO events VALUES(10,'middle','2025-12-01',1),(11,'middle','2025-12-01',1),(12,'middle','2025-12-01',1),(13,'moved','2026-12-01',1),(14,'next','2025-12-01',1),(15,'next','2025-12-02',1),(17,'tail','2026-02-01',1),(20,'z',NULL,1)")
	e := TiDBEngine{CompactChecks: true}
	s := groupSpec()
	cfg := s.TiDBScan
	cfg.GroupDatePrefix = true
	cfg.SampleFromHigh = true
	cfg.FirstPageReadTimeout, cfg.GroupReadTimeout = 5*time.Second, 5*time.Second
	cfg.RequestsPerSec, cfg.PageRows = 1000, 2
	opts := TiDBPreview{HighReadTimeout: 8 * time.Second, GroupDiscoveryTimeout: 10 * time.Second, FirstGroupReadTimeout: 8 * time.Second, ExtendFirstGroupSeek: true, ProbeHighGroup: true, ProbeGroupDate: true, ProbeFirstDate: true, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
	preview := func(v TiDBPreview) TiDBPlan {
		t.Helper()
		p, err := e.PlanWithPreview(ctx, c, s, CountRequest{Cap: 1, Timeout: 10 * time.Second}, v)
		if err != nil || p.Index != "by_time" || len(p.GroupColumns) != 2 {
			t.Fatal("preview", err, p.Fallback)
		}
		return p
	}
	old := preview(opts)
	writer, err := e.Acquire(ctx, c, old.Spec.Target, "lease")
	if err != nil {
		t.Fatal(err)
	}
	req := TiDBRequest{Writer: writer, Binding: Binding{TaskID: "task", RunID: "earlier", UnitID: "unit", Epoch: 1, ApprovedDigest: old.Digest}, Plan: old, Window: Window{Unlimited: true}, Remaining: Limits{BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: time.Second}, NextNumber: 1, UseFreshGroupReadTimeout: true, UseContinuedGroupReadTimeout: true}
	history := map[string]Cursor{}
	f := newTiDBFixture(t)
	save := f.hooks.AfterCommit
	f.hooks.AfterCommit = func(op context.Context, r Receipt) error {
		key := copyCursor(r.Batch.Next)
		if err := save(op, r); err != nil {
			return err
		}
		history[string(key.Key[0])] = key
		return nil
	}
	run, err := e.NewRun(ctx, c, req, f.hooks)
	if err != nil || !run.(*tidbRun).plan.continued {
		t.Fatal("fresh allowance", err)
	}
	out, err := run.Run(ctx)
	if err != nil || out.ConfirmedRows != 5 || out.Reason != oak.ControlledExhausted {
		t.Fatal("original run", err, out.ConfirmedRows)
	}
	// Remove the intermediate group. A later name must use the new
	// ordinal and may never stand in for the first group.
	exec("DELETE FROM events WHERE id=13")
	first := old.FirstGroupHint(history["row/1"])
	opts.ProbeProgress = true
	opts.ExtendProgressSeek = true
	for _, phase := range []string{"end/1", "end/2", "row/3", "end/3"} {
		opts.FirstGroup = old.ProgressGroupHint(history[phase], first)
		if opts.FirstGroup == nil || opts.FirstGroup.date.Valid || opts.FirstGroup.split.String != "middle" {
			t.Fatal("lost split", phase, history[phase].Confirmed)
		}
		// All the eligible rows disappeared, but the split is not proof of zero.
		p := preview(opts)
		if !p.firstGroup.Valid || p.Count.Rows != 0 || p.Count.State != "exact" || p.probeHit {
			t.Fatal("empty range", phase)
		}
	}
	exec("INSERT INTO events VALUES (16,'next','2025-10-02',0)")
	ordinary := opts
	ordinary.ProbeProgress = false
	ordinary.ExtendProgressSeek = false
	full := preview(ordinary)
	short := opts
	short.ExtendProgressSeek = false
	previous := preview(short)
	extended := preview(opts)
	opts.UseRemainingGroupBudget, opts.UseProgressTailBudget = true, true
	p := preview(opts)
	if !extended.probeHit || extended.Digest != p.Digest || extended.ScanStats.Requests != p.ScanStats.Requests {
		t.Fatal("tail changed plan or requests")
	}
	if !previous.probeHit || previous.Digest != p.Digest || previous.ScanStats.Requests != p.ScanStats.Requests {
		t.Fatal("unexpected change in plan or requests", previous.ScanStats, p.ScanStats)
	}
	if p.Count.Rows != 1 || p.Count.State != "at_least" || !p.firstGroup.Valid || !p.probeHit ||
		full.probeHit || p.Digest != full.Digest || p.ScanStats.Requests+2 != full.ScanStats.Requests {
		t.Fatal("wrong later candidate", p.ScanStats, full.ScanStats)
	}
	opts.ReverseProgressTail = true
	backward := preview(opts)
	if !backward.probeHit || backward.Digest != p.Digest || backward.ScanStats.Groups != p.ScanStats.Groups ||
		backward.ScanStats.Requests != p.ScanStats.Requests || backward.ScanStats.Rows != p.ScanStats.Rows {
		t.Fatal("changed discovery", p.ScanStats, backward.ScanStats)
	}
	// Keep the verified first split and use the later name solely for a
	// fresh existence check. Recheck the full prefix on an empty probe.
	opts.ProbeLaterGroup = true
	for _, phase := range []string{"end/3", "row/3"} {
		opts.FirstGroup = old.ProgressGroupHint(history[phase], first)
		later := preview(opts)
		if !later.probeHit || later.Digest != backward.Digest || later.ScanStats.Groups != backward.ScanStats.Groups ||
			later.ScanStats.Requests != backward.ScanStats.Requests+2 || later.ScanStats.Rows != backward.ScanStats.Rows+1 {
			t.Fatal("expected one extra ordered probe", phase, later.ScanStats, backward.ScanStats)
		}
		p = later
	}
	// The complete reverse discovery can split a fresh strict seek, never
	// skip the open gap. Check a lost zero-row receipt, a new group and a
	// vanished boundary before restoring the original fixture.
	if p.successorPage != 2 || len(p.successorSplits) < 2 || int64(len(p.successorSplits)) != p.ScanStats.Groups {
		t.Fatal("missing discovery boundaries")
	}
	fresh := req
	fresh.Plan, fresh.Binding.ApprovedDigest = p, p.Digest
	fresh.UseSuccessorReadBudget, fresh.UseProbedGroupReadTimeout = true, true
	for _, mode := range []string{"default", "split only", "lost", "dirty", "earlier", "vanished"} {
		fresh.Binding.RunID = "split-" + mode
		fresh.UseSuccessorSplits = mode != "default"
		fresh.ShareSuccessorPageBudget = mode != "split only"
		f = newTiDBFixture(t)
		if mode == "lost" {
			exec("INSERT INTO events VALUES (8,'min','2025-02-29',0)")
			f.hooks.AfterCommit = func(context.Context, Receipt) error { return errors.New("lost empty receipt") }
		} else if mode == "earlier" {
			exec("UPDATE events SET dt='2025-02-28' WHERE id=8")
		} else if mode == "vanished" {
			exec("INSERT INTO events VALUES (9,'other','2025-02-28',0)")
		}
		run, err = e.NewRun(ctx, c, fresh, f.hooks)
		if err != nil {
			t.Fatal("fresh run", err)
		}
		current := run.(*tidbRun)
		if (len(current.plan.successorSplits) != 0) != fresh.UseSuccessorSplits {
			t.Fatal("unexpected split activation", mode)
		}
		if !fresh.ShareSuccessorPageBudget || !fresh.UseSuccessorSplits {
			if current.plan.successorPage != 0 {
				t.Fatal("unrequested page allowance", mode)
			}
			continue
		}
		if current.plan.successorPage != 2 {
			t.Fatal("missing page allowance", mode)
		}
		if mode == "earlier" {
			pos := tidbPosition{ordinal: 1, seekSplit: p.successorSplits[1]}
			pos.fields[0] = p.successorSplits[0]
			query, seed, err := p.groupSeek(ctx, c, newTiDBLimiter(cfg, 5*time.Second, nil), &pos, false, "8000", false, false)
			if err != nil || !seed.prefixOnly || query.lower != "(\"middle\",\"next\")" {
				t.Fatal("unbounded successor gap", err)
			}
		}
		result, err := run.Run(ctx)
		switch mode {
		case "lost":
			if !errors.Is(err, ErrReceipt) || result.ConfirmedRows != 0 || result.DurableCursor != nil {
				t.Fatal("advanced on missing acknowledgement", err)
			}
		case "dirty":
			if !errors.Is(err, ErrTiDBISODate) || result.ConfirmedRows != 0 || f.receipts != 1 {
				t.Fatal("missed an intervening group", err)
			}
		default:
			want := int64(2)
			if mode == "vanished" {
				want = 1
			}
			if err != nil || result.ConfirmedRows != want || result.Reason != oak.ControlledExhausted {
				t.Fatal("incomplete strict scan", mode, err, result.ConfirmedRows)
			}
			var keep string
			if e := c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&keep); e != nil || keep != "17,20" {
				t.Fatal("wrong retained set", mode, e)
			}
		}
	}
	exec("DELETE FROM events WHERE id=16")
	if absent := preview(opts); absent.Count.Rows != 0 || absent.Count.State != "exact" || absent.probeHit {
		t.Fatal("missing group was treated as a hit")
	}
	exec("INSERT INTO events VALUES (16,'next','2026-03-01',0),(10,'middle','2025-09-01',1)")
	if miss := preview(opts); miss.probeHit || miss.Count.State != "at_least" || miss.Count.Rows != 1 {
		t.Fatal("miss hid an earlier row")
	}
	exec("DELETE FROM events WHERE id=10")
	exec("UPDATE events SET dt='2025-10-02' WHERE id=16")

	// With a first-group row receipt, only a hit on the fresh date
	// subset can move tail discovery. Check a vanished split, an older
	// arrival outside the subset and a matching row at the old date.
	byDate := opts
	byDate.ProbeLaterGroup = false
	byDate.FirstGroup = first
	if first == nil || !first.date.Valid {
		t.Fatal("no date")
	}
	for _, step := range []string{"absent", "earlier", "matching"} {
		if step == "earlier" {
			exec("INSERT INTO events VALUES (10,'middle','2025-09-01',1)")
		} else if step == "matching" {
			exec("INSERT INTO events VALUES (11,'middle','2025-12-03',1)")
		}
		byDate.ReverseProgressTail = false
		left := preview(byDate)
		byDate.ReverseProgressTail = true
		right := preview(byDate)
		if right.probeHit != (step == "matching") || left.Digest != right.Digest ||
			left.ScanStats.Requests != right.ScanStats.Requests || right.ScanStats.Groups != left.ScanStats.Groups ||
			right.Count.State != "at_least" || right.Count.Rows != 1 {
			t.Fatal(step, left.ScanStats, right.ScanStats)
		}
	}
	exec("DELETE FROM events WHERE id IN (10,11)")
	var decoded TiDBPlan
	raw, err := json.Marshal(p)
	if err != nil || json.Unmarshal(raw, &decoded) != nil || decoded.probeHit || decoded.firstGroup.Valid || len(decoded.successorSplits) != 0 || decoded.successorPage != 0 {
		t.Fatal("exposed discovery evidence", err)
	}
	query, seed, err := p.groupSeek(ctx, c, newTiDBLimiter(cfg, 5*time.Second, nil), nil, false, "8000", true, false)
	if err != nil || !seed.prefixOnly || query.lower != "[\"\",\"middle\")" {
		t.Fatal("unbounded initial seek", err)
	}
	// A row in a vanished group, a smaller group, NULL and a later handle
	// arrive after preview. Retain the frozen high key and validate each date.
	exec("INSERT INTO events VALUES(1,NULL,'2025-02-29',0),(2,'alpha','2025-09-01',0),(3,'middle','2025-11-01',0),(21,'middle','2025-11-01',0)")
	req.Plan = p
	req.UseProbedGroupReadTimeout = true
	req.UseSuccessorReadBudget = true
	req.Binding.RunID = "fresh"
	req.Binding.ApprovedDigest = p.Digest
	for _, mode := range []string{"dirty", "before_commit", ""} {
		if mode == "before_commit" {
			exec("UPDATE events SET dt='2025-02-28' WHERE id=1")
		}
		f = newTiDBFixture(t)
		f.fault = mode
		run, err = e.NewRun(ctx, c, req, f.hooks)
		if err != nil || !run.(*tidbRun).plan.probeHit {
			t.Fatal(err)
		}
		result, err := run.Run(ctx)
		if run.(*tidbRun).plan.probeHit {
			t.Fatal("a new earlier group did not consume the allowance")
		}
		if mode != "" {
			if err == nil || result.DurableCursor != nil || result.ConfirmedRows != 0 || mode == "dirty" && !errors.Is(err, ErrTiDBISODate) {
				t.Fatal("advanced on fault", mode, err)
			}
		} else if err != nil || result.ConfirmedRows != 4 || result.Reason != oak.ControlledExhausted {
			t.Fatal("incomplete scan", err, result.ConfirmedRows)
		}
	}
	var left string
	if err = c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left); err != nil || left != "17,20,21" {
		t.Fatal("retained set", err, left)
	}
	// A failed acknowledgement after a real commit is never retried.
	exec("INSERT INTO events VALUES (6,'alpha','2025-09-02',0),(7,'alpha','2025-09-02',0),(8,'alpha','2025-09-02',0)")
	req.Plan = preview(opts)
	req.Binding.RunID = "receipt"
	req.Binding.ApprovedDigest = req.Plan.Digest
	f = newTiDBFixture(t)
	f.fault = "receipt"
	run, err = e.NewRun(ctx, c, req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	out, err = run.Run(ctx)
	var remain int
	if qerr := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE g='alpha'").Scan(&remain); qerr != nil {
		t.Fatal(qerr)
	}
	if !errors.Is(err, ErrReceipt) || out.Ack != Unconfirmed || out.Effect != Committed || out.DurableCursor != nil || out.ConfirmedRows != 0 || f.receipts != 1 || remain != 1 {
		t.Fatal("unsafe receipt advance", err, remain)
	}

	// Each exhausted group still needs its own acknowledgement. The
	// preview must not hide a dirty date in a later group.
	exec("DELETE FROM events")
	exec("INSERT INTO events VALUES (1,'a','2026-02-01',0),(2,'b','2026-02-01',0),(3,'c','2025-01-01',0)")
	opts.FirstGroup = nil
	req.Plan = preview(opts)
	req.Binding.RunID, req.Binding.ApprovedDigest = "empty-prefix", req.Plan.Digest
	for _, mode := range []string{"lost", "dirty", "valid"} {
		if mode == "dirty" {
			exec("UPDATE events SET dt='2025-02-29' WHERE id=3")
		} else if mode == "valid" {
			exec("UPDATE events SET dt='2025-02-28' WHERE id=3")
		}
		f = newTiDBFixture(t)
		save = f.hooks.AfterCommit
		f.hooks.AfterCommit = func(op context.Context, receipt Receipt) error {
			if mode == "lost" && receipt.Number == 2 {
				return errors.New("lost empty acknowledgement")
			}
			return save(op, receipt)
		}
		run, err = e.NewRun(ctx, c, req, f.hooks)
		if err != nil || run.(*tidbRun).successors.extra != 3*time.Second {
			t.Fatal("missing successor budget", err)
		}
		out, err = run.Run(ctx)
		if mode == "valid" {
			if err != nil || out.ConfirmedRows != 1 || f.receipts != 4 {
				t.Fatal("successor not reached", err, out.ConfirmedRows, f.receipts)
			}
			continue
		}
		want, count := ErrTiDBISODate, 2
		if mode == "lost" {
			want, count = ErrReceipt, 1
		}
		if !errors.Is(err, want) || out.ConfirmedRows != 0 || out.DurableCursor == nil ||
			out.DurableCursor.Number != count || f.receipts != count {
			t.Fatal("advanced without proof", mode, err, f.receipts)
		}
	}
	if err = c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left); err != nil || left != "1,2" {
		t.Fatal("wrong successor result", err)
	}
	exec("DROP TABLE events")
	exec(ddl)
	exec("INSERT INTO events VALUES(1,'middle','2025-12-01',0)")
	if preview(opts).firstGroup.Valid {
		t.Fatal("same-name replacement retained split")
	}
}
