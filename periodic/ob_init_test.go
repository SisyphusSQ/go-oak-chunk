package periodic

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

func TestOBBoundRejection(t *testing.T) {
	for _, tc := range []struct {
		fault string
		stage string
		safe  bool
	}{
		{"index", "ob_init_index", true}, {"tablet", "ob_batch_drift", true}, {"probe_rollback", "ob_init_rollback", false},
		{"ignored_options", "ob_tx_binding", true}, {"init_proxy", "ob_registered_route", true}, {"probe_both", "ob_route_read", false},
		{"probe_begin", "ob_init_begin", false}, {"canceled", "ob_init_index", false}, {"lost", "ob_init_index", false},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			f := obWriters(t, 4, true)
			f.fault = tc.fault
			f.probe = func(id int64, q string, in bool) error {
				if id == 2 && in && q == obIndexSQL {
					if tc.fault == "index" {
						return &mysql.MySQLError{Number: 4012, Message: "private raw text"}
					}
					if tc.fault == "lost" {
						return io.ErrUnexpectedEOF
					}
					if tc.fault == "canceled" {
						return context.Canceled
					}
				}
				return nil
			}
			runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
			stage, slot, num, _, ok := f.engine.InitializationRejection(err)
			if runner != nil || err == nil || ok != tc.safe || stage != tc.stage || slot < 1 || f.writes.Load() != 0 || f.commits.Load() != 0 || len(f.calls) != 0 || strings.Contains(err.Error(), "private") {
				t.Fatalf("err=%v stage=%q slot=%d proof=%t", err, stage, slot, ok)
			}
			if tc.fault == "index" && (slot != 2 || num != 4012 || !errors.Is(err, ErrStructure)) {
				t.Fatal(slot, num, err)
			}
			if _, _, _, _, ok := f.engine.InitializationRejection(errors.Join(err, ErrRollback)); ok {
				t.Fatal("joined proof accepted")
			}
		})
	}
}

func TestOBBoundWriters(t *testing.T) {
	for _, n := range []int{2, 4, 8} {
		f := obWriters(t, n, true)
		var concurrent, peak, reads atomic.Int32
		f.probe = func(id int64, q string, in bool) error {
			if q == obIndexSQL {
				if !in {
					t.Error("unbound catalog")
				}
				reads.Add(1)
				v := concurrent.Add(1)
				for old := peak.Load(); old < v && !peak.CompareAndSwap(old, v); old = peak.Load() {
				}
				time.Sleep(3 * time.Millisecond)
				concurrent.Add(-1)
			}
			return nil
		}
		runner, bound, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
		if err != nil || len(bound) != n || peak.Load() > 2 || int(reads.Load()) != n || concurrent.Load() != 0 {
			t.Fatalf("n=%d err=%v peak=%d reads=%d", n, err, peak.Load(), reads.Load())
		}
		f.probe = nil
		out, err := runner.Run(context.Background())
		if err != nil || out.ConfirmedRows != int64(n*2) || int(f.commits.Load()) != 2*n {
			t.Fatalf("n=%d result=%+v err=%v", n, out, err)
		}
	}
}

func TestOBBoundSiblingRollbackLost(t *testing.T) {
	f := obWriters(t, 4, true)
	f.fault = "peer_rollback"
	var reads atomic.Int32
	f.probe = func(id int64, q string, in bool) error {
		if in && q == obIndexSQL {
			if id == 1 {
				return &mysql.MySQLError{Number: 1142}
			}
			if id == 2 {
				reads.Add(1)
				return &mysql.MySQLError{Number: 4012}
			}
			t.Error("launched another pair after failure")
		}
		return nil
	}
	runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
	_, slot, _, _, safe := f.engine.InitializationRejection(err)
	if runner != nil || safe || slot != 1 || !errors.Is(err, ErrRollback) || reads.Load() != 1 || f.writes.Load() != 0 || len(f.calls) != 0 {
		t.Fatal(slot, safe, err, reads.Load())
	}
}

func TestOBBoundInvalidRegistration(t *testing.T) {
	for _, fault := range []string{"duplicate", "swapped", "cancel"} {
		f := obWriters(t, 2, true)
		ctx, cancel := context.WithCancel(context.Background())
		switch fault {
		case "duplicate":
			f.req.Writers[1].OBRoute.Proxy = f.req.Writers[0].OBRoute.Proxy
		case "swapped":
			f.conns[0], f.conns[1] = f.conns[1], f.conns[0]
		case "cancel":
			cancel()
		}
		r, _, err := f.engine.NewBoundRun(ctx, f.conns, f.req, f.hooks)
		cancel()
		if _, _, _, _, ok := f.engine.InitializationRejection(err); ok || r != nil || err == nil || f.writes.Load() != 0 {
			t.Fatal(fault, err)
		}
	}
}

func TestOBProxyMarkerAfterSetTransaction(t *testing.T) {
	f := obWriters(t, 2, true)
	var idle, active atomic.Int32
	f.probe = func(id int64, q string, in bool) error {
		if strings.Contains(q, "@@SESSION.ob_proxy_set_trx_executed") && in {
			return &mysql.MySQLError{Number: 4016, Message: "Internal error"}
		}
		if q == "SHOW PROXYSESSION VARIABLES ALL LIKE 'ob_proxy_set_trx_executed'" {
			if in {
				active.Add(1)
			} else {
				idle.Add(1)
			}
		}
		return nil
	}
	runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil || idle.Load() != 2 || active.Load() != 4 {
		t.Fatalf("init: idle=%d active=%d err=%v", idle.Load(), active.Load(), err)
	}
	out, err := runner.Run(context.Background())
	if err != nil || out.ConfirmedRows != 4 || idle.Load() != 6 || active.Load() != 16 || f.commits.Load() != 4 {
		t.Fatalf("batch: idle=%d active=%d rows=%d err=%v", idle.Load(), active.Load(), out.ConfirmedRows, err)
	}
}

func TestOBProxyMarkerErrorDoesNotAuthorize(t *testing.T) {
	for _, inTx := range []bool{false, true} {
		f := obWriters(t, 2, true)
		var calls atomic.Int32
		f.probe = func(id int64, q string, in bool) error {
			if id == 1 && q == obTxMarkerSQL && in == inTx {
				calls.Add(1)
				return &mysql.MySQLError{Number: 4016, Message: "private proxy error"}
			}
			return nil
		}
		runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
		stage, slot, number, _, closed := f.engine.InitializationRejection(err)
		if runner != nil || !errors.Is(err, ErrIdentity) || strings.Contains(err.Error(), "private") || stage != "ob_tx_binding" || slot != 1 || number != 4016 || closed != inTx || calls.Load() != 1 || len(f.calls) != 0 || f.writes.Load() != 0 {
			t.Fatalf("inTx=%t stage=%s slot=%d number=%d closed=%t err=%v", inTx, stage, slot, number, closed, err)
		}
	}
}
