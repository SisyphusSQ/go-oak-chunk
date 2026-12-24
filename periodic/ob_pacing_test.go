package periodic

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestOBIndependentAggregateRate(t *testing.T) {
	// Advance the bucket explicitly. Concurrent writers may spend a total
	// of one initial burst; the rate is never multiplied by parallelism.
	var l obRate
	l.init(8*600, 5000)
	now := time.Now().Add(time.Hour)
	l.last = now
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if d := l.take(600); d != 0 {
				t.Errorf("unexpected initial delay %s", d)
			}
		}()
	}
	wg.Wait()
	l.update(now.Add(time.Second))
	if l.available != 0 || l.held != l.capacity {
		t.Fatal("slow preparation banked another burst")
	}
	for i := 0; i < 8; i++ {
		l.spend(600)
	}
	if d := l.take(600); d != 120*time.Millisecond {
		t.Fatalf("delay %s", d)
	}
	l.update(now.Add(time.Second + 120*time.Millisecond))
	if l.take(600) != 0 || l.take(1) != 200*time.Microsecond {
		t.Fatal("aggregate rate exceeded")
	}
	l.discard()
	if l.take(600) != 0 || l.take(1) == 0 {
		t.Fatal("wrong unissued refund")
	}
	l.spend(600)
	l.update(now.Add(7 * 24 * time.Hour))
	if l.available != l.capacity || l.held != 0 {
		t.Fatal("idle time exceeded burst bound")
	}
}

func TestOBIndependentThrottleCancellation(t *testing.T) {
	var l obRate
	l.init(8000, 1)
	if l.take(8000) != 0 {
		t.Fatal("initial reservation denied")
	}
	l.spend(8000)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := l.reserve(ctx, 1000); !errors.Is(err, context.Canceled) || l.held != 0 {
		t.Fatalf("rate wait err=%v held=%d", err, l.held)
	}
}

func TestOBIndependentTimingAndRate(t *testing.T) {
	f := independentFixture(t, 2)
	f.req.Remaining.RowsPerSec = 10
	phases := make(map[string]int)
	f.req = f.engine.WithIndependentPartitions(f.req, func(name string, elapsed time.Duration) {
		if elapsed < 0 {
			t.Errorf("negative %s time", name)
		}
		phases[name]++
		if name == "receipt" {
			panic("broken observer")
		}
	})
	var issue []time.Time
	grant := f.hooks.BeforeStatementWave
	f.hooks.BeforeStatementWave = func(ctx context.Context, batches []Batch) ([]StatementPermit, error) {
		for range batches {
			issue = append(issue, time.Now())
		}
		return grant(ctx, batches)
	}
	out, err := f.obRun()
	if err != nil || out.ConfirmedRows != 4 || len(issue) != 4 || issue[3].Sub(issue[0]) < 200*time.Millisecond {
		t.Fatalf("aggregate grants=%v rows=%d err=%v", issue, out.ConfirmedRows, err)
	}
	for _, key := range []string{"permit", "throttle", "receipt"} {
		if phases[key] < 1 || phases[key] > 4 {
			t.Fatalf("bad event counts %v", phases)
		}
	}
	for _, key := range []string{"prepare_isolation", "prepare_begin", "prepare_pin", "prepare_binding",
		"prepare", "delete", "post_delete_route", "commit", "receipt_wait",
		"receipt_order", "receipt_coordinator", "receipt_permit_overlap", "receipt_previous_overlap",
		"queue", "queue_receive", "queue_ready", "queue_issue", "queue_receipt_overlap", "queue_permit_overlap", "precheck", "gate"} {
		if phases[key] != 4 {
			t.Fatalf("bad attempt counts %v", phases)
		}
	}
	for _, key := range []string{"prepare_session", "prepare_table", "prepare_safety", "prepare_recheck", "prepare_table_miss", "delete_cached", "delete_checked"} {
		if phases[key] != 2 {
			t.Fatalf("unexpected cache sample counts: %v", phases)
		}
	}
	if phases["prepare_catalog"] < 1 || phases["prepare_catalog"] > 2 || phases["candidate"] != 6 || len(phases) != 33 {
		t.Fatalf("bad sample coverage %v", phases)
	}
}
