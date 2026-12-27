package periodic

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type cooperativeTiDBParent struct {
	readDrainParent
	cause error
}

func (p cooperativeTiDBParent) TiDBReadDrainCause() error { return p.cause }

func TestTiDBReadDrain(t *testing.T) {
	planned := errors.New("draining")
	failure := errors.New("invalid row")
	for _, mode := range []string{"finish", "failure", "unrelated cancel", "joined", "plain", "hard stop", "hard error", "statement budget", "window budget", "stall", "before dispatch"} {
		t.Run(mode, func(t *testing.T) {
			hard, kill := context.WithCancel(context.Background())
			defer kill()
			signal, cancel := context.WithCancelCause(hard)
			defer cancel(nil)
			source := readDrainParent{Context: hard, read: signal}
			var parent context.Context = cooperativeTiDBParent{source, planned}
			if mode == "plain" {
				parent = source
			}
			window := Window{Unlimited: true}
			budget := 3 * time.Second
			if mode == "statement budget" {
				budget = 90 * time.Millisecond
			}
			if mode == "window budget" {
				window = Window{End: time.Now().Add(90 * time.Millisecond)}
			}
			_, read, stop := runContexts(parent, window, nil)
			defer stop()
			l := newTiDBLimiter(groupSpec().TiDBScan, budget, nil)
			if mode == "before dispatch" {
				cancel(planned)
			}
			entered := 0
			err := l.do(read, false, func(op context.Context) (int, error) {
				entered++
				start := time.Now()
				switch mode {
				case "before dispatch":
					t.Fatal("admitted a read after the signal")
				case "unrelated cancel":
					cancel(context.Canceled)
				case "joined":
					cancel(errors.Join(planned, failure))
				default:
					cancel(planned)
				}
				<-read.Done()
				switch mode {
				case "finish", "failure":
					select {
					case <-op.Done():
						t.Fatal("interrupted the driver on soft stop")
					case <-time.After(25 * time.Millisecond):
					}
					if mode == "failure" {
						return 0, failure
					}
					return 1, nil
				case "stall", "statement budget", "window budget":
					expected := 90 * time.Millisecond
					if mode == "stall" {
						expected = time.Second
					}
					select {
					case <-op.Done():
						elapsed := time.Since(start)
						if elapsed < expected-45*time.Millisecond || elapsed > expected+350*time.Millisecond {
							t.Fatalf("wrong budget %v", elapsed)
						}
					case <-time.After(expected + 400*time.Millisecond):
						t.Fatal("unbounded grace")
					}
				default:
					if mode == "hard stop" || mode == "hard error" {
						kill()
					}
					select {
					case <-op.Done():
					case <-time.After(250 * time.Millisecond):
						t.Fatal("delayed a hard cancellation")
					}
				}
				if mode == "hard error" {
					return 0, errors.Join(failure, op.Err())
				}
				return 0, op.Err()
			})
			want := error(context.Canceled)
			if mode == "failure" {
				want = failure
			}
			if mode == "statement budget" || mode == "window budget" {
				want = context.DeadlineExceeded
			}
			if mode == "hard error" {
				if !errors.Is(err, failure) || !errors.Is(err, context.Canceled) {
					t.Fatal("lost driver failure during shutdown", err)
				}
			} else if err != want {
				t.Fatalf("want %v got %v", want, err)
			}
			if err = l.do(read, false, func(context.Context) (int, error) { t.Fatal("read after cancellation"); return 0, nil }); err == nil {
				t.Fatal("missing stop")
			}
			if int(l.stats.Requests) != entered {
				t.Fatal(l.stats.Requests, entered)
			}
		})
	}
}

func TestTiDBCooperativeStopAfterReceipt(t *testing.T) {
	f := newGroupedFixture(t)
	if err := f.preview(); err != nil {
		t.Fatal(err)
	}
	run := f.runner()
	soft := errors.New("planned stop")
	read, stop := context.WithCancelCause(context.Background())
	defer stop(nil)
	parent := cooperativeTiDBParent{readDrainParent{context.Background(), read}, soft}
	reads := 0
	if err := f.conn.Raw(func(raw any) error {
		raw.(*mysqlScript).observeSQL = func(op context.Context, q string) {
			if !strings.HasPrefix(q, "SELECT /*+") || !strings.Contains(q, "FORCE INDEX (`idx_g`)") || !strings.HasSuffix(q, "LIMIT ?") {
				return
			}
			reads++
			if reads == 2 {
				if f.receipts != 1 {
					t.Fatal("missing first receipt")
				}
				stop(soft)
				select {
				case <-op.Done():
					t.Fatal("aborted the borrowed connection")
				case <-time.After(30 * time.Millisecond):
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	out, err := run.Run(parent)
	if err != context.Canceled || reads != 2 || f.writes != 1 || f.commits != 1 || f.receipts != 1 || out.ConfirmedRows != 1 || out.Phase != "select" || out.Effect != NoWrite || out.Ack != NotDue || out.DurableCursor == nil || out.DurableCursor.Number != 1 {
		t.Fatalf("reads=%d writes=%d commits=%d receipts=%d result=%+v err=%v", reads, f.writes, f.commits, f.receipts, out, err)
	}
	if err := run.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := (TiDBEngine{}).Release(context.Background(), f.conn, f.req.Writer); err != nil {
		t.Fatal(err)
	}
}

func TestTiDBReadDrainLocal(t *testing.T) {
	conn, _ := isolatedTiDB(t)
	ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	current := func() uint64 {
		t.Helper()
		var id uint64
		if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil || id == 0 {
			t.Fatal("session check", err)
		}
		return id
	}
	id := current()
	soft := errors.New("planned stop")
	signal, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	parent := cooperativeTiDBParent{readDrainParent{ctx, signal}, soft}
	_, read, stop := runContexts(parent, Window{Unlimited: true}, nil)
	defer stop()
	l := newTiDBLimiter(groupSpec().TiDBScan, 2*time.Second, nil)
	var value int
	var driverErr error
	err := l.do(read, false, func(op context.Context) (int, error) {
		timer := time.AfterFunc(50*time.Millisecond, func() { cancel(soft) })
		defer timer.Stop()
		driverErr = conn.QueryRowContext(op, "SELECT SLEEP(0.2)").Scan(&value)
		return 1, driverErr
	})
	if err != context.Canceled || driverErr != nil || value != 0 || l.stats.Requests != 1 || id != current() {
		t.Fatal("expected one completed read on the original connection", err, driverErr, value, l.stats)
	}
}
