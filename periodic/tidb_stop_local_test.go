package periodic

import (
	"context"
	"testing"
	"time"
)

// Use the driver's default prepared statements. A parameterized cluster
// query containing CONNECTION_ID() produces a plan-cache warning on TiDB 8.5.
func TestTiDBStopLocal(t *testing.T) {
	writer, db := startIsolatedTiDB(t, true)
	db.SetMaxIdleConns(0)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := writer.ExecContext(ctx, "CREATE TABLE events (id BIGINT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	engine := TiDBEngine{}
	session, err := engine.Acquire(ctx, writer, groupSpec().Target, "old-worker")
	if err != nil {
		t.Fatal(err)
	}
	prior := Prior{Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", ApprovedDigest: "digest", Epoch: 1}, Writers: []Session{session}}
	observer, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	check := func(state, basis string) {
		t.Helper()
		proof, err := engine.VerifyStopped(ctx, observer, prior)
		if err != nil || proof.State != state || len(proof.Evidence) != 1 {
			t.Fatalf("expected %s, got %s, err=%v", state, proof.State, err)
		}
		if proof.Evidence[0].Basis != basis || proof.Evidence[0].Session != session {
			t.Fatalf("unexpected evidence for %s: %s", state, proof.Evidence[0].Basis)
		}
	}
	check("active", "writer_present")
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	// COM_QUIT may finish asynchronously. Synchronize on the local process
	// list only. The SDK must independently prove both cluster views clean.
	for {
		var n int
		if err := observer.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID=?", session.ConnectionID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	check("stopped", "cluster_session_and_transaction_absent")
}
