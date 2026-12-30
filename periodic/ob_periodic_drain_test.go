package periodic

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestOBPartitionDrainDeadline(t *testing.T) {
	for _, scenario := range []string{"before", "committed", "receipt_failure", "canceled"} {
		t.Run(scenario, func(t *testing.T) {
			f := independentFixture(t, 2)
			var due atomic.Bool
			due.Store(scenario == "before")
			end := time.Now().Add(time.Minute)
			record := f.hooks.AfterCommitWave
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f.hooks.AfterCommitWave = func(op context.Context, batch []Receipt) error {
				due.Store(true)
				if scenario == "receipt_failure" {
					return errors.New("lost receipt")
				}
				if scenario == "canceled" {
					cancel()
				}
				return record(op, batch)
			}
			runner, e := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
			if e != nil {
				t.Fatal(e)
			}
			r := runner.(*obRun)
			r.now = func() time.Time {
				if due.Load() {
					return end
				}
				return time.Now()
			}
			if r.SetPartitionDrainDeadlineV1(time.Time{}) || !r.SetPartitionDrainDeadlineV1(end) || r.SetPartitionDrainDeadlineV1(end) {
				t.Fatal("invalid deadline binding")
			}
			out, err := r.Run(ctx)
			if r.SetPartitionDrainDeadlineV1(end) || r.Wait(context.Background()) != nil {
				t.Fatal("lifecycle")
			}
			if scenario == "receipt_failure" || scenario == "canceled" {
				if err == nil || out.Phase == "ob_time_budget" {
					t.Fatalf("masked %s: %+v", scenario, out.Result)
				}
				return
			}
			if err != nil || out.Reason != oak.ControlledBudgetReached || out.Phase != "ob_time_budget" || out.Frozen || len(out.Pending)+len(out.Deferred) != 0 || out.ConfirmedRows != int64(len(f.receipts)) || out.CommittedRows != out.ConfirmedRows || int(f.commits.Load()) != len(f.receipts) {
				t.Fatalf("err=%v out=%+v receipts=%d", err, out.Result, len(f.receipts))
			}
			if (scenario == "before") != (len(f.receipts) == 0) || len(f.receipts) > 2 {
				t.Fatalf("issued beyond drain: %d", len(f.receipts))
			}
		})
	}
}

func TestOBDrainDuringAdmittedWave(t *testing.T) {
	for _, independent := range []bool{false, true} {
		f := independentFixture(t, 2)
		f.req.IndependentPartitions = independent
		at := time.Now().Add(30 * time.Second)
		var admitted atomic.Bool
		issue := f.hooks.BeforeStatementWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
			if admitted.Swap(true) {
				t.Error("second wave admitted after stop")
			}
			return issue(ctx, bs)
		}
		runner, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		r := runner.(*obRun)
		r.now = func() time.Time {
			if admitted.Load() {
				return at
			}
			return time.Now()
		}
		if !r.SetPartitionDrainDeadlineV1(at) {
			t.Fatal("drain unavailable")
		}
		out, err := r.Run(context.Background())
		if err != nil || out.Phase != "ob_time_budget" || !admitted.Load() || out.Frozen || out.NextNumber != len(f.receipts)+1 || len(f.receipts) < 1 || len(f.receipts) > 2 || len(f.receipts) != int(f.commits.Load()) {
			t.Fatalf("independent=%t receipt count=%d outcome=%+v err=%v", independent, len(f.receipts), out.Result, err)
		}
	}
}

func TestOBPartitionDrainRejectsUnsettledResults(t *testing.T) {
	f := obWriters(t, 1, true)
	runner, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	r := runner.(*obRun)
	if r.SetPartitionDrainDeadlineV1(time.Now()) {
		t.Fatal("bound non-partition strategy")
	}
	for _, out := range []OBResult{{Frozen: true}, {Pending: []Batch{{}}}, {Result: Result{Ack: Unconfirmed}}, {Result: Result{Effect: Unknown}}, {Result: Result{CommittedRows: 1}}} {
		if err := r.finishDrain(context.Background(), context.Background(), &out); !errors.Is(err, ErrReceipt) || out.Phase == "ob_time_budget" {
			t.Fatalf("unsettled result: %v", err)
		}
	}
}
