package periodic

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func recoveryRoundTrip[T any](t *testing.T, source T) T {
	t.Helper()
	blob, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	var restored T
	if err = json.Unmarshal(blob, &restored); err != nil {
		t.Fatal(err)
	}
	return restored
}

func TestRecoveryOBGap(t *testing.T) {
	for _, fault := range []string{"commit", "receipt"} {
		t.Run(fault, func(t *testing.T) {
			f := obTest(t, true)
			rows := int64(2)
			f.req.Remaining.Rows = &rows
			first, err := f.obRun()
			if err != nil || first.ConfirmedRows != 2 {
				t.Fatal(first, err)
			}
			f.req.Confirmed, f.req.NextNumber = first.ConfirmedRows, first.NextNumber
			f.req.Binding.Epoch++
			if _, err = f.obRun(); !errors.Is(err, ErrCursor) || f.writes.Load() != 2 {
				t.Fatal("resume without vector", err)
			}
			f.req.Resume = recoveryRoundTrip(t, first.Cursors)
			f.rendezvous = make(chan struct{})
			f.fault = fault
			audits := 0
			f.hooks.AfterCommit = func(ctx context.Context, r Receipt) error {
				if r.Number == 3 {
					if fault != "receipt" || OBReceiptDeferred(ctx) {
						t.Fatal("unexpected #3 receipt")
					}
					return ErrReceipt
				}
				if !OBReceiptDeferred(ctx) || r.Number != 4 || r.CommittedRows != 2 || r.AffectedRows != 1 || r.Batch.Next.Number != 0 || len(r.Batch.Next.Key) != 0 {
					t.Fatalf("unsafe audit %+v", r)
				}
				audits++
				return nil
			}
			out, runErr := f.obRun()
			if runErr == nil || !out.Frozen || out.ConfirmedRows != 2 || out.NextNumber != 5 || len(out.Pending) != 2 || len(out.Deferred) != 1 || audits != 1 || f.peak.Load() != 2 || f.writes.Load() != 4 {
				t.Fatal(out, runErr)
			}
			if out.Deferred[0].Number != 4 || out.Dispositions[4].Ack != Unconfirmed {
				t.Fatal(out)
			}
			snapshot := recoveryRoundTrip(t, out.Cursors)
			if !reflect.DeepEqual(snapshot, first.Cursors) {
				t.Fatal(snapshot)
			}
			f.req.Resume, f.req.NextNumber = snapshot, out.NextNumber
			if _, err = f.obRun(); !errors.Is(err, ErrCursor) || f.writes.Load() != 4 {
				t.Fatal("gap replay", err)
			}
			if fault == "commit" {
				if out.Effect != Unknown || out.CommittedRows != 3 || out.LastReceipt != nil {
					t.Fatalf("unknown commit: %+v", out)
				}
				return
			}
			if !errors.Is(runErr, ErrReceipt) || out.Ack != Unconfirmed || out.CommittedRows != 4 || out.LastReceipt == nil || out.LastReceipt.Number != 3 {
				t.Fatalf("missing commit evidence: %+v", out)
			}
			// Only known commits can be reconciled. The deferred audit callback
			// has no usable checkpoint, but the result retains both receipts.
			const total int64 = 4
			durable := out.ConfirmedRows
			for _, receipt := range recoveryRoundTrip(t, []Receipt{*out.LastReceipt, out.Deferred[0]}) {
				durable += receipt.AffectedRows
				c := receipt.Batch.Next
				if c.Confirmed != durable || c.Number != receipt.Number {
					t.Fatalf("inconsistent receipt: %+v", receipt)
				}
				snapshot[c.Partition] = c
			}
			if durable != total {
				t.Fatal(durable)
			}
			f.req.Resume = recoveryRoundTrip(t, snapshot)
			f.req.Confirmed, f.req.NextNumber = durable, out.NextNumber
			rows = total - durable
			f.rendezvous = nil
			f.fault = ""
			repaired, err := f.obRun()
			if err != nil || repaired.ConfirmedRows != total || f.writes.Load() != 4 || repaired.Batches != 0 || repaired.Reason != oak.ControlledBudgetReached {
				t.Fatal(repaired, err)
			}
		})
	}
}

func TestRecoveryTiDBTuple(t *testing.T) {
	f := newTiDBFixture(t)
	if err := f.setup(); err != nil {
		t.Fatal(err)
	}
	n := int64(1)
	f.req.Remaining.Rows = &n
	first, err := f.runner().Run(context.Background())
	if err != nil || first.ConfirmedRows != 1 {
		t.Fatal(first, err)
	}
	if err = (TiDBEngine{}).Release(context.Background(), f.conn, f.req.Writer); err != nil {
		t.Fatal(err)
	}
	f.connection++
	f.req.Writer.ConnectionID++
	f.req.Writer.Worker = "lease-v2"
	f.req.Binding.Epoch++
	f.req.NextNumber, f.req.Confirmed = 2, 1
	if _, err = (TiDBEngine{}).NewRun(context.Background(), f.conn, f.req, f.hooks); !errors.Is(err, ErrCursor) || f.writes != 1 {
		t.Fatal("missing tuple", err)
	}
	f.req.Plan = recoveryRoundTrip(t, f.req.Plan)
	f.req.Resume = recoveryRoundTrip(t, first.DurableCursor)
	second, err := f.runner().Run(context.Background())
	if err != nil || second.ConfirmedRows != 2 || f.high != 1 || f.writes != 2 || f.receipts != 2 {
		t.Fatal(second, err)
	}
	if first.DurableCursor == nil || second.DurableCursor == nil ||
		!reflect.DeepEqual(first.DurableCursor.Key, [][]byte{[]byte("a"), []byte("8")}) ||
		!reflect.DeepEqual(second.DurableCursor.Key, [][]byte{[]byte("B"), []byte("9")}) {
		t.Fatalf("unexpected tuple progression: %+v -> %+v", first.DurableCursor, second.DurableCursor)
	}
}

func TestRecoveryPrimaryEmpty(t *testing.T) {
	f := newPrimaryFixture(t)
	f.request.Scan.Rows = 2
	if _, err := f.runner().Run(context.Background()); err != nil || f.deletes != 0 || f.saved.Scanned != 2 || f.saved.Elapsed <= 0 || f.saved.After != "2" || f.saved.High != "4" {
		t.Fatal(f.saved, err)
	}
	checkpoint := recoveryRoundTrip(t, f.saved)
	f.request.Binding.Epoch++
	f.request.Checkpoint = &checkpoint
	out, err := f.runner().Run(context.Background())
	if err != nil || out.Phase != PrimaryYield || out.Reason != oak.ControlledBudgetReached || f.highReads != 1 || f.deletes != 0 || f.saved != checkpoint {
		t.Fatalf("empty segment lost scan progress: %+v saved=%+v err=%v", out, f.saved, err)
	}
}
