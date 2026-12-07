package replication

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"

	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// OpenDB gives each test an independent scripted driver without registering a global name.
type queryFunc func(context.Context, string, []driver.NamedValue) (driver.Rows, error)
type script struct{ query queryFunc }

func (s script) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (s script) Driver() driver.Driver                        { return s }
func (s script) Open(string) (driver.Conn, error)             { return s, nil }
func (s script) QueryContext(c context.Context, q string, a []driver.NamedValue) (driver.Rows, error) {
	return s.query(c, q, a)
}
func (script) Prepare(string) (driver.Stmt, error) { panic("unexpected prepare") }
func (script) Begin() (driver.Tx, error)           { panic("unexpected transaction") }
func (script) Close() error                        { return nil }

type resultRows struct {
	cols []string
	data [][]driver.Value
	end  error
}

func (r *resultRows) Columns() []string { return r.cols }
func (r *resultRows) Close() error      { return nil }
func (r *resultRows) Next(out []driver.Value) error {
	if len(r.data) == 0 {
		if r.end != nil {
			return r.end
		}
		return io.EOF
	}
	copy(out, r.data[0])
	r.data = r.data[1:]
	return nil
}
func result(cols []string, rows ...[]driver.Value) driver.Rows {
	return &resultRows{cols: cols, data: rows}
}
func scriptedDB(t *testing.T, q queryFunc) *sql.DB {
	t.Helper()
	db := sql.OpenDB(script{q})
	t.Cleanup(func() { db.Close() })
	return db
}
func connFor(t *testing.T, db *sql.DB) *sql.Conn {
	t.Helper()
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

const sensitiveDriverText = "synthetic-driver-private-message"

var probeEndpoint = Endpoint{Name: "east", Host: "db-fixture.invalid", Port: 3317}
var modernColumns = []string{"Replica_IO_Running", "Replica_SQL_Running", "Seconds_Behind_Source", "Channel_Name", "Source_Server_Id"}
var legacyColumns = []string{"Slave_IO_Running", "Slave_SQL_Running", "Seconds_Behind_Master", "Channel_Name", "Master_Server_Id"}

func dbDial(db *sql.DB) DialFunc {
	return func(ctx context.Context, ep Endpoint) (*sql.Conn, error) { return db.Conn(ctx) }
}
func newTestProber(t *testing.T, c Config, dial DialFunc, primary *sql.Conn) Prober {
	t.Helper()
	p, err := NewProber(context.Background(), c, dial, primary)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	return p
}
func checkSnap(t *testing.T, p Prober, want State, lag time.Duration) Snapshot {
	t.Helper()
	s, err := p.Probe(context.Background())
	if err != nil || s.Healthy != (want == StateOK) || s.Reason != want || s.Max != lag || s.ObservedAt.IsZero() {
		t.Fatalf("unexpected snapshot %+v err %v, want %s/%v", s, err, want, lag)
	}
	for _, samp := range s.Samples {
		if samp.ObservedAt.IsZero() {
			t.Fatal("missing observation time")
		}
	}
	for _, hidden := range []string{probeEndpoint.Host, sensitiveDriverText} {
		if strings.Contains(fmt.Sprint(s), hidden) {
			t.Fatal("probe exposed private diagnostics")
		}
	}
	return s
}

func TestStatusVersionMatrix(t *testing.T) {
	for _, v := range []struct{ v, stmt string }{{"5.7.44", "SHOW SLAVE STATUS"}, {"8.0.21-log", "SHOW SLAVE STATUS"}, {"8.0.22", "SHOW REPLICA STATUS"}, {"8.4.0", "SHOW REPLICA STATUS"}} {
		for _, cols := range [][]string{modernColumns, legacyColumns} {
			for _, tc := range []struct {
				name         string
				io, sql, lag driver.Value
				reason       State
			}{
				{"healthy", "Yes", "Yes", int64(17), StateOK}, {"null", "Yes", "Yes", nil, StateNullLag},
				{"io", "Connecting", "Yes", int64(0), StateIOStopped}, {"sql", "Yes", "No", int64(0), StateSQLStopped},
				{"negative", "Yes", "Yes", int64(-1), StateUnknown}, {"overflow", "Yes", "Yes", int64(math.MaxInt64), StateUnknown},
			} {
				t.Run(v.v+"/"+cols[0]+"/"+tc.name, func(t *testing.T) {
					db := scriptedDB(t, func(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
						switch q {
						case "SELECT @@version":
							return result([]string{"version"}, []driver.Value{v.v}), nil
						case v.stmt:
							return result(cols, []driver.Value{tc.io, tc.sql, tc.lag, "selected", int64(11)}, []driver.Value{"Yes", "Yes", int64(2), "second", int64(12)}), nil
						}
						return nil, errors.New(sensitiveDriverText)
					})
					p := newTestProber(t, Config{Endpoints: []Endpoint{probeEndpoint}}, dbDial(db), nil)
					var lag time.Duration
					if tc.reason == StateOK {
						lag = 17 * time.Second
					}
					s := checkSnap(t, p, tc.reason, lag)
					if s.Samples[0].Endpoint != "east" || s.Samples[0].State != tc.reason {
						t.Fatal(s)
					}
				})
			}
		}
	}
}

func TestProbeUnavailableAndChannels(t *testing.T) {
	for _, tc := range []struct {
		name, channel string
		columns       []string
		data          [][]driver.Value
		end           error
		state         State
		lag           time.Duration
	}{
		{"empty", "", modernColumns, nil, nil, StateNotReplica, 0},
		{"lag absent", "", modernColumns[:2], [][]driver.Value{{"Yes", "Yes"}}, nil, StateColumnMissing, 0},
		{"thread absent", "", modernColumns[1:], [][]driver.Value{{"Yes", int64(0), "a", int64(2)}}, nil, StateColumnMissing, 0},
		{"channel absent", "a", modernColumns[:3], [][]driver.Value{{"Yes", "Yes", int64(0)}}, nil, StateColumnMissing, 0},
		{"no match", "other", modernColumns, [][]driver.Value{{"Yes", "Yes", int64(1), "a", int64(2)}}, nil, StateNotReplica, 0},
		{"ignore other", "a", modernColumns, [][]driver.Value{{"Yes", "No", nil, "b", int64(2)}, {"Yes", "Yes", int64(9), "a", int64(3)}}, nil, StateOK, 9 * time.Second},
		{"bad second", "", modernColumns, [][]driver.Value{{"Yes", "Yes", int64(0), "a", int64(2)}, {"Yes", "No", nil, "b", int64(3)}}, nil, StateSQLStopped, 0},
		{"read timeout", "", modernColumns, nil, context.DeadlineExceeded, StateTimeout, 0},
		{"iteration", "", modernColumns, [][]driver.Value{{"Yes", "Yes", int64(0), "a", int64(2)}}, errors.New(sensitiveDriverText), StateUnreachable, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := scriptedDB(t, func(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
				if q == "SELECT @@version" {
					return result([]string{"v"}, []driver.Value{"8.4.0"}), nil
				}
				return &resultRows{tc.columns, tc.data, tc.end}, nil
			})
			checkSnap(t, newTestProber(t, Config{Endpoints: []Endpoint{probeEndpoint}, Channel: tc.channel}, dbDial(db), nil), tc.state, tc.lag)
		})
	}
}

func TestHeartbeatBySource(t *testing.T) {
	for _, tc := range []struct {
		name   string
		row    []driver.Value
		id     driver.Value
		reason State
		lag    time.Duration
	}{
		{"ok", []driver.Value{int64(1500000)}, int64(7), StateOK, 1500 * time.Millisecond},
		{"null", []driver.Value{nil}, int64(7), StateNullLag, 0}, {"missing", nil, int64(7), StateNullLag, 0},
		{"future", []driver.Value{int64(-1)}, int64(7), StateUnknown, 0}, {"overflow", []driver.Value{int64(math.MaxInt64)}, int64(7), StateUnknown, 0},
		{"no source", nil, nil, StateUnknown, 0}, {"error", nil, int64(8), StateUnreachable, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := scriptedDB(t, func(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
				switch q {
				case "SELECT @@version":
					return result([]string{"v"}, []driver.Value{"5.7.40"}), nil
				case "SHOW SLAVE STATUS":
					return result(legacyColumns, []driver.Value{"Yes", "Yes", int64(11), "A", tc.id}), nil
				case "SELECT TIMESTAMPDIFF(MICROSECOND, ts, UTC_TIMESTAMP(6)) FROM `audit`.`heartbeat` WHERE server_id = ?":
					if len(args) != 1 || args[0].Value != tc.id {
						return nil, errors.New("wrong source")
					}
					if tc.name == "error" {
						return nil, errors.New(sensitiveDriverText)
					}
					if tc.row == nil {
						return result([]string{"us"}), nil
					}
					return result([]string{"us"}, tc.row), nil
				default:
					return nil, errors.New("unexpected query")
				}
			})
			checkSnap(t, newTestProber(t, Config{Endpoints: []Endpoint{probeEndpoint}, Source: SourceHeartbeat, HeartbeatTable: "audit.heartbeat"}, dbDial(db), nil), tc.reason, tc.lag)
		})
	}
}

func TestParallelProbeRecoveryAndQuorum(t *testing.T) {
	eps := []Endpoint{probeEndpoint, {Name: "west", Host: "other-fixture.invalid", Port: 3306}}
	var calls atomic.Int32
	var broken atomic.Bool
	broken.Store(true)
	db := scriptedDB(t, func(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
		if q == "SELECT @@version" {
			return result([]string{"v"}, []driver.Value{"8.4.1"}), nil
		}
		return result(modernColumns, []driver.Value{"Yes", "Yes", int64(1), "", int64(1)}), nil
	})
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	dial := func(ctx context.Context, e Endpoint) (*sql.Conn, error) {
		calls.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if broken.Load() && e.Name == "west" {
			return nil, errors.New(sensitiveDriverText)
		}
		return db.Conn(ctx)
	}
	p := newTestProber(t, Config{Endpoints: eps, MinHealthy: 1}, dial, nil)
	done := make(chan Snapshot, 1)
	go func() { s, _ := p.Probe(context.Background()); done <- s }()
	for range eps {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("endpoints did not dial concurrently")
		}
	}
	close(release)
	s := <-done
	if s.Healthy || s.Reason != StateUnreachable || s.Samples[1].State != StateUnreachable || strings.Contains(fmt.Sprint(s), sensitiveDriverText) {
		t.Fatal(s)
	}
	broken.Store(false)
	checkSnap(t, p, StateOK, time.Second)
	if calls.Load() != 4 {
		t.Fatal(calls.Load())
	}
	checkSnap(t, newTestProber(t, Config{Endpoints: eps, MinHealthy: 3}, dial, nil), StateUnknown, time.Second)
}

func TestProbeFailureStages(t *testing.T) {
	for _, tc := range []struct {
		stage string
		state State
	}{{"dial", StateUnreachable}, {"nil", StateUnreachable}, {"version", StateUnreachable}, {"bad version", StateUnknown}, {"status", StateUnreachable}, {"timeout", StateTimeout}} {
		t.Run(tc.stage, func(t *testing.T) {
			db := scriptedDB(t, func(ctx context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
				if q == "SELECT @@version" && tc.stage != "version" {
					v := "8.4.0"
					if tc.stage == "bad version" {
						v = "invalid"
					}
					return result([]string{"v"}, []driver.Value{v}), nil
				}
				if tc.stage == "timeout" {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return nil, errors.New(sensitiveDriverText)
			})
			dial := func(c context.Context, _ Endpoint) (*sql.Conn, error) {
				if tc.stage == "dial" {
					return nil, errors.New(sensitiveDriverText)
				}
				if tc.stage == "nil" {
					return nil, nil
				}
				return db.Conn(c)
			}
			checkSnap(t, newTestProber(t, Config{Endpoints: []Endpoint{probeEndpoint}, ProbeTimeout: 100 * time.Millisecond}, dial, nil), tc.state, 0)
		})
	}
}

func TestConfigAndLifecycle(t *testing.T) {
	ctx := context.Background()
	dial := func(context.Context, Endpoint) (*sql.Conn, error) { return nil, nil }
	base := Config{Endpoints: []Endpoint{probeEndpoint}}
	for _, c := range []Config{{}, {Discover: true}, {Endpoints: base.Endpoints, ProbeTimeout: 3 * time.Second}, {Endpoints: base.Endpoints, ProbeTimeout: -1},
		{Endpoints: base.Endpoints, MinHealthy: -1}, {Endpoints: base.Endpoints, Source: 17}, {Endpoints: []Endpoint{probeEndpoint, probeEndpoint}},
		{Endpoints: []Endpoint{{Name: probeEndpoint.Host, Host: probeEndpoint.Host, Port: 3306}}},
		{Endpoints: []Endpoint{{Name: "east", Host: " ", Port: 3306}}}, {Endpoints: []Endpoint{{Name: "label", Host: "test", Port: 65536}}},
		{Endpoints: base.Endpoints, Source: SourceHeartbeat, HeartbeatTable: "db.table.extra"},
		{Endpoints: base.Endpoints, Source: SourceHeartbeat, HeartbeatTable: "bad`id"},
	} {
		if _, err := NewProber(ctx, c, dial, nil); err != errConfig {
			t.Fatal("expected static configuration error")
		}
	}
	if _, err := NewProber(ctx, base, nil, nil); err != errConfig {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := NewProber(canceled, base, dial, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	p := newTestProber(t, base, dial, nil)
	if _, err := p.Probe(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if s, err := p.Probe(ctx); err == nil || s.Healthy {
		t.Fatal(s, err)
	}
}

func TestDiscovery(t *testing.T) {
	for _, tc := range []struct {
		name, version, statement string
		cols                     []string
		rows                     [][]driver.Value
		want                     State
	}{
		{"legacy", "8.0.21", "SHOW SLAVE HOSTS", []string{"Host", "Server_id", "Port"}, [][]driver.Value{{"discovered.invalid", int64(8), int64(3318)}}, StateOK},
		{"modern", "8.0.22", "SHOW REPLICAS", []string{"Port", "Host", "User", "Password", "Server_id"}, [][]driver.Value{{int64(3318), "discovered.invalid", "ignored", "test-only", int64(8)}}, StateOK},
		{"empty", "8.4.0", "SHOW REPLICAS", []string{"Host", "Server_id", "Port"}, nil, StateNotReplica},
		{"cols", "8.4.0", "SHOW REPLICAS", []string{"Host", "Server_id"}, nil, StateColumnMissing},
		{"bad port", "8.4.0", "SHOW REPLICAS", []string{"Host", "Server_id", "Port"}, [][]driver.Value{{"test", int64(1), "invalid"}}, StateUnknown},
		{"zero port", "8.4.0", "SHOW REPLICAS", []string{"Host", "Server_id", "Port"}, [][]driver.Value{{"test", int64(1), int64(0)}}, StateUnknown},
		{"bad id", "8.4.0", "SHOW REPLICAS", []string{"Host", "Server_id", "Port"}, [][]driver.Value{{"test", nil, int64(3318)}}, StateUnknown},
		{"failed", "8.4.0", "SHOW REPLICAS", nil, nil, StateUnreachable},
		{"iteration", "8.4.0", "SHOW REPLICAS", []string{"Host", "Server_id", "Port"}, nil, StateUnreachable},
		{"bad version", "oops", "", nil, nil, StateUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var finds atomic.Int32
			primaryDB := scriptedDB(t, func(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
				if q == "SELECT @@version" {
					return result([]string{"v"}, []driver.Value{tc.version}), nil
				}
				if q != tc.statement || tc.name == "failed" {
					return nil, errors.New(sensitiveDriverText)
				}
				finds.Add(1)
				if tc.name == "iteration" {
					return &resultRows{cols: tc.cols, end: errors.New(sensitiveDriverText)}, nil
				}
				return result(tc.cols, tc.rows...), nil
			})
			replica := scriptedDB(t, func(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
				if q == "SELECT @@version" {
					return result([]string{"v"}, []driver.Value{"8.4.1"}), nil
				}
				return result(modernColumns, []driver.Value{"Yes", "Yes", int64(1), "", int64(1)}), nil
			})
			dial := func(c context.Context, e Endpoint) (*sql.Conn, error) {
				if e != (Endpoint{Name: "replica-8", Host: "discovered.invalid", Port: 3318}) {
					return nil, errors.New("wrong dial endpoint")
				}
				return replica.Conn(c)
			}
			primary := connFor(t, primaryDB)
			p := newTestProber(t, Config{Discover: true}, dial, primary)
			var lag time.Duration
			if tc.want == StateOK {
				lag = time.Second
			}
			for range 2 {
				checkSnap(t, p, tc.want, lag)
			}
			if tc.want == StateOK && finds.Load() != 2 {
				t.Fatal("missing rediscovery")
			}
		})
	}
}

func TestHeartbeatUsesEachSelectedChannel(t *testing.T) {
	for _, tc := range []struct {
		channel string
		want    time.Duration
		queries int
	}{{"", 8 * time.Second, 2}, {"b", time.Second, 1}} {
		var count atomic.Int32
		db := scriptedDB(t, func(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
			switch q {
			case "SELECT @@version":
				return result([]string{"v"}, []driver.Value{"8.4.0"}), nil
			case "SHOW REPLICA STATUS":
				return result(modernColumns, []driver.Value{"Yes", "Yes", int64(0), "a", int64(5)}, []driver.Value{"Yes", "Yes", int64(0), "b", int64(6)}), nil
			case "SELECT TIMESTAMPDIFF(MICROSECOND, ts, UTC_TIMESTAMP(6)) FROM `heartbeat` WHERE server_id = ?":
				count.Add(1)
				switch args[0].Value {
				case int64(5):
					return result([]string{"us"}, []driver.Value{int64(8000000)}), nil
				case int64(6):
					return result([]string{"us"}, []driver.Value{int64(1000000)}), nil
				}
			}
			return nil, errors.New(sensitiveDriverText)
		})
		p := newTestProber(t, Config{Endpoints: []Endpoint{probeEndpoint}, Source: SourceHeartbeat, HeartbeatTable: "heartbeat", Channel: tc.channel}, dbDial(db), nil)
		checkSnap(t, p, StateOK, tc.want)
		if int(count.Load()) != tc.queries {
			t.Fatal("unexpected number of heartbeat sources")
		}
	}
}

func TestDiscoveryAndConfiguredEndpointsCountDistinctAddresses(t *testing.T) {
	primaryDB := scriptedDB(t, func(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
		if q == "SELECT @@version" {
			return result([]string{"v"}, []driver.Value{"8.4.0"}), nil
		}
		return result([]string{"Host", "Port", "Server_id"}, []driver.Value{probeEndpoint.Host, int64(probeEndpoint.Port), int64(8)}), nil
	})
	replicaDB := scriptedDB(t, func(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
		if q == "SELECT @@version" {
			return result([]string{"v"}, []driver.Value{"8.4.0"}), nil
		}
		return result(modernColumns, []driver.Value{"Yes", "Yes", int64(0), "", int64(2)}), nil
	})
	p := newTestProber(t, Config{Endpoints: []Endpoint{probeEndpoint}, Discover: true, MinHealthy: 2}, dbDial(replicaDB), connFor(t, primaryDB))
	s := checkSnap(t, p, StateUnknown, 0)
	if len(s.Samples) != 1 || s.Samples[0].Endpoint != probeEndpoint.Name {
		t.Fatal("duplicate discovery or configured name changed")
	}
}
