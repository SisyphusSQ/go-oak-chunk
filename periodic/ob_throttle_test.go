//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

func TestOBIndependentThrottledPeer(t *testing.T) {
	for _, name := range []string{"lock_wait_retry", "read_drain"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				testOBThrottledPeer(t, name == "read_drain")
			})
		})
	}
}

func testOBThrottledPeer(t *testing.T, stop bool) {
	f := independentFixture(t, 2)
	f.req.Remaining.RowsPerSec = 10
	read, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Register p1 first so its receipt can advance while p0 is writing.
	// Together they spend all initial credit. Virtual time stays fixed
	// until p1 has read its next page and blocked on the rate limiter.
	peerWriting, victimWriting := make(chan struct{}), make(chan struct{})
	var peerReads atomic.Int32
	f.probe = func(_ int64, q string, _ bool) error {
		if strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
			if strings.Contains(q, "PARTITION (`p0`)") {
				<-peerWriting
			} else {
				peerReads.Add(1)
			}
		}
		return nil
	}
	f.deleteResult = func(id int64) (driver.Result, error) {
		switch f.writes.Load() {
		case 1:
			if id != 2 {
				t.Error("expected p1 first")
			}
			close(peerWriting)
			<-victimWriting
		case 2:
			close(victimWriting)
			synctest.Wait()
			if peerReads.Load() != 2 || len(f.receipts) != 1 {
				t.Error("peer did not reach second page")
			}
			if stop {
				cancel()
			} else {
				return nil, &mysql.MySQLError{Number: 1205}
			}
		}
		return driver.RowsAffected(1), nil
	}
	var releases int
	f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
		if b.Number != 2 || b.Next.Partition != "p0" || d.ErrorNumber != 1205 {
			t.Error("unexpected lock wait")
		}
		releases++
		return nil
	}
	runner, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	out, err := runner.Run(readDrainParent{context.Background(), read})
	if stop {
		if !errors.Is(err, context.Canceled) || releases != 0 || f.writes.Load() != 2 || out.ConfirmedRows != 2 ||
			len(f.receipts) != 2 || out.NextNumber != 3 || out.Frozen || len(out.Pending) != 0 {
			t.Fatalf("drain err=%v writes=%d confirmed=%d receipts=%d next=%d", err, f.writes.Load(), out.ConfirmedRows, len(f.receipts), out.NextNumber)
		}
		return
	}
	if err != nil || out.Reason != oak.ControlledExhausted || out.Frozen || out.ConfirmedRows != 4 || releases != 1 || f.deleteRollbacks.Load() != 1 ||
		f.writes.Load() != 5 || len(f.receipts) != 4 || out.NextNumber != 6 || len(out.Pending) != 0 {
		t.Fatalf("retry err=%v rows=%d releases=%d receipts=%d next=%d", err, out.ConfirmedRows, releases, len(f.receipts), out.NextNumber)
	}
	for _, part := range []string{"p0", "p1"} {
		var keys []string
		for _, rc := range f.receipts {
			if rc.Batch.Next.Partition == part {
				keys = append(keys, string(rc.Batch.Next.Key[0]))
			}
		}
		if len(out.Cursors[part].Key) == 0 || len(keys) != 2 || keys[0] != "1" || keys[1] != "2" || string(out.Cursors[part].Key[0]) != "2" {
			t.Fatalf("%s committed keys %v", part, keys)
		}
	}
}
