package periodic

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

func TestOBCommitDiagnosticPerWriter(t *testing.T) {
	f, ledger := obLockWriters(t, -1, nil)
	f.commitError = func(id int64) error {
		if id == 1 {
			return &mysql.MySQLError{Number: 6002, Message: "private server text"}
		}
		return fmt.Errorf("private network detail: %w", io.ErrUnexpectedEOF)
	}
	res, err := f.obRun()
	if !errors.Is(err, ErrCommitUnknown) || !res.Frozen || res.Reason != oak.ControlledUnknown ||
		res.ConfirmedRows != 0 || len(res.Pending) != 2 || len(*ledger) != 0 || f.writes.Load() != 2 || f.commits.Load() != 2 {
		t.Fatalf("incorrect settlement: err=%v effect=%v phase=%v", err, res.Effect, res.Phase)
	}
	if strings.Contains(fmt.Sprint(err, res.Dispositions), "private") {
		t.Fatal("commit diagnostic retained raw error text")
	}
	for _, b := range res.Pending {
		d := res.Dispositions[b.Number]
		if d.Phase != "commit" || d.Effect != Unknown || d.Ack != NotDue || d.Delete.Kind != "" ||
			d.Commit.Before < d.Delete.Before+d.Delete.Elapsed || d.Commit.Elapsed < 0 {
			t.Fatalf("batch %d: %+v", b.Number, d)
		}
		if b.Number == 1 && (d.Commit.Kind != "server" || d.Commit.ErrorNumber != 6002) ||
			b.Number == 2 && (d.Commit.Kind != "incomplete_response" || d.Commit.ErrorNumber != 0) {
			t.Fatalf("writer attribution: %d %+v", b.Number, d.Commit)
		}
	}
}

func TestOBCommitFailureNeverAuthorizesRetry(t *testing.T) {
	for _, tc := range []struct {
		cause  error
		kind   string
		number uint16
	}{
		{&mysql.MySQLError{Number: 1205, Message: "private"}, "server", 1205},
		{driver.ErrBadConn, "connection_lost", 0},
		{sql.ErrTxDone, "transaction_done", 0},
		{context.DeadlineExceeded, "deadline", 0},
		{context.Canceled, "canceled", 0},
		{errors.New("private"), "commit", 0},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			f, ledger := obLockWriters(t, -1, nil)
			f.hooks.ReleaseTerminalLockWait = f.hooks.ReleaseLockWait
			f.commitError = func(id int64) error {
				if id == 1 {
					return tc.cause
				}
				return nil
			}
			out, err := f.obRun()
			d := out.Dispositions[1]
			if !errors.Is(err, ErrCommitUnknown) || !out.Frozen || len(*ledger) != 0 || out.ConfirmedRows != 0 ||
				out.CommittedRows != 1 || len(out.Deferred) != 1 || len(out.Pending) != 2 || f.writes.Load() != 2 ||
				d.Effect != Unknown || d.Commit.Kind != tc.kind || d.Commit.ErrorNumber != tc.number ||
				out.Dispositions[2].Commit != (OBCommitDiagnostic{}) || len(out.Cursors) != 0 {
				t.Fatalf("err=%v ledger=%v dispositions=%+v", err, *ledger, out.Dispositions)
			}
		})
	}
}

func TestOBCommitDiagnosticIgnoresPreCommitRouteFailure(t *testing.T) {
	f := obProxyTest(t)
	f.fault = "commit_drift"
	out, err := f.obRun()
	if !errors.Is(err, ErrCommitUnknown) || out.StructureStage != "ob_tx_commit_route" || !out.Frozen {
		t.Fatalf("stage %s err=%v", out.StructureStage, err)
	}
	for _, disp := range out.Dispositions {
		if disp.Commit != (OBCommitDiagnostic{}) {
			t.Fatal("route error claimed as a COMMIT")
		}
	}
}

func TestOBCommitDiagnosticsDoNotRetainMessages(t *testing.T) {
	d := obCommitDiagnostic(&mysql.MySQLError{Number: 0, Message: "private"}, time.Second, time.Millisecond)
	if d.Kind != "commit" || d.ErrorNumber != 0 || d.Before != time.Second || d.Elapsed != time.Millisecond {
		t.Fatal(d)
	}
}
