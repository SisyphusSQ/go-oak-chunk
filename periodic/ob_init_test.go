package periodic

import (
	"context"
	"database/sql"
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
				if id == 2 && !in && q == obIndexIDSQL {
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
			if q == obIndexIDSQL {
				if in {
					t.Error("catalog read inside write/probe transaction")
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
		if !in && q == obIndexIDSQL {
			if id == 1 {
				return &mysql.MySQLError{Number: 1142}
			}
			if id > 2 {
				t.Error("launched another pair after failure")
			}
		}
		if in && id == 2 && q == obRouteSQL {
			reads.Add(1)
			return &mysql.MySQLError{Number: 4012}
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
	if err != nil || out.ConfirmedRows != 4 || idle.Load() != 6 || active.Load() != 20 || f.commits.Load() != 4 {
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

func TestOBCatalogOutsideTxPreservesProxyMarker(t *testing.T) {
	f := obWriters(t, 2, true)
	var catalogCalls atomic.Int32
	f.probe = func(id int64, q string, in bool) error {
		switch q {
		case obTenantSQL, obLocalIndexSQL, obIndexIDSQL, obIndexColsSQL, obPartitionsSQL, obTabletLocsSQL, obColumnsSQL, obPrimarySQL:
			if in {
				t.Errorf("writer %d executed heavy catalog query inside transaction: %s", id, q)
			}
			catalogCalls.Add(1)
		}
		return nil
	}
	runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatalf("init failed: %v", err)
	}
	out, err := runner.Run(context.Background())
	if err != nil || out.ConfirmedRows != 4 || f.commits.Load() != 4 || catalogCalls.Load() == 0 {
		t.Fatalf("run failed: out=%+v err=%v catalogCalls=%d", out, err, catalogCalls.Load())
	}
}

func TestOBBatchCatalogPreservesErrorNumber(t *testing.T) {
	f := obWriters(t, 2, true)
	runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	f.probe = func(id int64, q string, in bool) error {
		if id == 1 && !in && q == obIndexIDSQL {
			return &mysql.MySQLError{Number: 4012, Message: "private OB_TIMEOUT"}
		}
		return nil
	}
	out, err := runner.Run(context.Background())
	if !errors.Is(err, ErrStructure) || out.StructureStage != "ob_init_index" || out.StructureErrorNumber != 4012 || out.StructureBatch != 1 || out.Frozen || f.writes.Load() != 0 || strings.Contains(err.Error(), "private") {
		t.Fatalf("stage=%q num=%d batch=%d frozen=%t writes=%d err=%v", out.StructureStage, out.StructureErrorNumber, out.StructureBatch, out.Frozen, f.writes.Load(), err)
	}
}

func TestOBBatchCatalogSeparateBudget(t *testing.T) {
	f := obWriters(t, 2, true)
	runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	// Observe each writer's actual contexts instead of sleeping inside a
	// short wall-clock budget. A pin needs a fresh, full statement budget
	// after the catalog read has finished and its context was canceled.
	var pins atomic.Int32
	budget := f.req.Remaining.Statement
	start := time.Now()
	configureOBDrivers(t, f, func(_ uint64, script *mysqlScript) {
		var catalog context.Context
		var observed time.Time
		script.observeSQL = func(ctx context.Context, query string) {
			switch {
			case query == obIndexIDSQL:
				catalog, observed = ctx, time.Now()
				if end, ok := catalog.Deadline(); !ok || end.Before(start.Add(budget)) || end.After(observed.Add(budget)) {
					t.Error("missing catalog statement budget")
				}
			case strings.HasSuffix(query, "LIMIT 0 FOR UPDATE"):
				deadline, timed := ctx.Deadline()
				if catalog == nil || !errors.Is(catalog.Err(), context.Canceled) ||
					!timed || deadline.Before(observed.Add(budget)) || deadline.After(time.Now().Add(budget)) {
					t.Error("transaction did not get a new budget after catalog recheck")
				}
				catalog = nil
				pins.Add(1)
			}
		}
	})
	out, err := runner.Run(context.Background())
	if err != nil || pins.Load() != 4 || out.ConfirmedRows != 4 || f.commits.Load() != 4 {
		t.Fatalf("expected separate catalog/tx budgets to succeed: out=%+v err=%v", out, err)
	}
}

func TestOBTableSwapAfterCatalogRecheck(t *testing.T) {
	f := obWriters(t, 2, true)
	runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	f.fault = "table_intx"
	out, err := runner.Run(context.Background())
	if !errors.Is(err, ErrIdentity) || out.StructureStage != "ob_table_mismatch" || out.StructureBatch != 1 || out.Frozen || f.writes.Load() != 0 {
		t.Fatalf("stage=%q batch=%d frozen=%t writes=%d err=%v", out.StructureStage, out.StructureBatch, out.Frozen, f.writes.Load(), err)
	}
}

func TestOBInTxTableIDMarkerFlipRefusedBeforeGuard(t *testing.T) {
	f := obWriters(t, 2, true)
	runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	f.fault = "tableid_drops_marker"
	out, err := runner.Run(context.Background())
	if !errors.Is(err, ErrIdentity) || out.StructureStage != "ob_tx_binding" || out.StructureBatch != 1 || !out.Dispositions[1].BeforeGuard || out.Frozen || f.writes.Load() != 0 {
		t.Fatalf("stage=%q batch=%d beforeGuard=%t frozen=%t writes=%d err=%v", out.StructureStage, out.StructureBatch, out.Dispositions[1].BeforeGuard, out.Frozen, f.writes.Load(), err)
	}
}

func TestOBInitPhase1SafetyProofCounterexamples(t *testing.T) {
	t.Run("stale_tx_before_phase1", func(t *testing.T) {
		f := obWriters(t, 2, true)
		f.fault = "stale_tx"
		f.probe = func(id int64, q string, in bool) error {
			if !in && q == obIndexIDSQL {
				return &mysql.MySQLError{Number: 1142}
			}
			return nil
		}
		runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
		stage, _, _, _, confirmed := f.engine.InitializationRejection(err)
		if runner != nil || confirmed || stage != "ob_tx_binding" || f.writes.Load() != 0 {
			t.Fatalf("stage=%q confirmed=%t err=%v", stage, confirmed, err)
		}
	})
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"ErrPktSync", mysql.ErrPktSync},
		{"ErrPktSyncMul", mysql.ErrPktSyncMul},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := obWriters(t, 2, true)
			f.probe = func(id int64, q string, in bool) error {
				if id == 2 && !in && q == obIndexIDSQL {
					return tc.err
				}
				return nil
			}
			runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
			stage, _, _, _, confirmed := f.engine.InitializationRejection(err)
			if runner != nil || confirmed || stage != "ob_init_index" || !errors.Is(err, sql.ErrConnDone) || f.writes.Load() != 0 {
				t.Fatalf("stage=%q confirmed=%t err=%v", stage, confirmed, err)
			}
		})
	}
	t.Run("dup_tablet_part_close_err", func(t *testing.T) {
		f := obWriters(t, 2, true)
		f.fault = "dup_tablet_part_close_err"
		runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
		stage, _, _, _, confirmed := f.engine.InitializationRejection(err)
		if runner != nil || confirmed || stage != "ob_init_tablets" || !errors.Is(err, sql.ErrConnDone) || !errors.Is(err, ErrStructure) || f.writes.Load() != 0 {
			t.Fatalf("stage=%q confirmed=%t err=%v", stage, confirmed, err)
		}
	})
}

func TestOBInTxSafetyDriftAndMarkerFlipRefused(t *testing.T) {
	t.Run("trigger_intx", func(t *testing.T) {
		f := obWriters(t, 2, true)
		runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		f.fault = "trigger_intx"
		out, err := runner.Run(context.Background())
		if !errors.Is(err, ErrStructure) || out.StructureStage != "ob_batch_catalog" || out.StructureBatch != 1 || out.Frozen || f.writes.Load() != 0 {
			t.Fatalf("stage=%q batch=%d frozen=%t writes=%d err=%v", out.StructureStage, out.StructureBatch, out.Frozen, f.writes.Load(), err)
		}
	})
	t.Run("safety_drops_marker", func(t *testing.T) {
		f := obWriters(t, 2, true)
		runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		f.fault = "safety_drops_marker"
		out, err := runner.Run(context.Background())
		if !errors.Is(err, ErrIdentity) || out.StructureStage != "ob_tx_binding" || out.StructureBatch != 1 || !out.Dispositions[1].BeforeGuard || out.Frozen || f.writes.Load() != 0 {
			t.Fatalf("stage=%q batch=%d beforeGuard=%t frozen=%t writes=%d err=%v", out.StructureStage, out.StructureBatch, out.Dispositions[1].BeforeGuard, out.Frozen, f.writes.Load(), err)
		}
	})
}

func TestOBInTxSessionDriftRefused(t *testing.T) {
	f := obWriters(t, 2, true)
	runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	f.fault = "autocommit_intx"
	out, err := runner.Run(context.Background())
	if !errors.Is(err, ErrIdentity) || out.StructureStage != "ob_autocommit_mismatch" || out.StructureBatch != 1 || out.Frozen || f.writes.Load() != 0 {
		t.Fatalf("stage=%q batch=%d frozen=%t writes=%d err=%v", out.StructureStage, out.StructureBatch, out.Frozen, f.writes.Load(), err)
	}
}

func TestOBSplitCatalogEdgeCases(t *testing.T) {
	for _, fault := range []string{"extra_tablet_part", "dup_tablet_part", "no_local_index", "ambiguous_index_id"} {
		t.Run(fault, func(t *testing.T) {
			f := obWriters(t, 2, true)
			runner, _, err := f.engine.NewBoundRun(context.Background(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			f.fault = fault
			out, err := runner.Run(context.Background())
			if !errors.Is(err, ErrStructure) || out.StructureStage != "ob_batch_catalog" || out.Frozen || f.writes.Load() != 0 {
				t.Fatalf("fault=%s stage=%q frozen=%t writes=%d err=%v", fault, out.StructureStage, out.Frozen, f.writes.Load(), err)
			}
		})
	}
	t.Run("multi_local_index_picks_valid", func(t *testing.T) {
		f := obWriters(t, 2, true)
		f.fault = "multi_local_index"
		p, err := f.engine.Plan(context.Background(), f.obConn(99, true), f.req.Plan.Spec, CountRequest{Cap: 1, Timeout: time.Second})
		if err != nil || p.Index != "ix_ts" || p.IndexID != 71 {
			t.Fatalf("plan=%+v err=%v", p, err)
		}
	})
}
