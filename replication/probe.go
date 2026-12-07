// Package replication samples MySQL replicas and controls admission to cleanup batches.
package replication

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SisyphusSQ/go-oak-chunk/v3/internal/replicastatus"
)

// Endpoint.Name is a caller-assigned, non-sensitive label. Host is dial-only.
type Endpoint struct {
	Name, Host string
	Port       int
}

// DialFunc must honor ctx. Each successful call transfers a dedicated Conn
// to the prober. The caller owns its pool, credentials and driver logging.
type DialFunc func(ctx context.Context, ep Endpoint) (*sql.Conn, error)

type Source int

const (
	SourceSecondsBehind Source = iota
	SourceHeartbeat
)

type State string

const (
	StateOK            State = "ok"
	StateSQLStopped    State = "sql_stopped"
	StateIOStopped     State = "io_stopped"
	StateNullLag       State = "null_lag"
	StateNotReplica    State = "not_replica"
	StateUnreachable   State = "unreachable"
	StateTimeout       State = "timeout"
	StateColumnMissing State = "column_missing"
	StateUnknown       State = "unknown"
)

type Config struct {
	Endpoints      []Endpoint
	Discover       bool
	MinHealthy     int
	Source         Source
	HeartbeatTable string
	Channel        string
	ProbeTimeout   time.Duration
}

type Sample struct {
	Endpoint   string
	Lag        time.Duration
	State      State
	ObservedAt time.Time
}
type Snapshot struct {
	Max        time.Duration
	Samples    []Sample
	Healthy    bool
	Reason     State
	ObservedAt time.Time
}

type Prober interface {
	Probe(context.Context) (Snapshot, error)
	Close() error
}

type prober struct {
	cfg          Config
	dial         DialFunc
	primary      *sql.Conn
	heartbeatSQL string
	closed       atomic.Bool
}

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
var label = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,63}$`)
var errConfig = errors.New("invalid replication probe configuration")

// NewProber borrows primary for discovery; its owner closes it after probing ends.
func NewProber(ctx context.Context, cfg Config, dial DialFunc, primary *sql.Conn) (Prober, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.MinHealthy == 0 {
		cfg.MinHealthy = 1
	}
	if cfg.ProbeTimeout == 0 {
		cfg.ProbeTimeout = time.Second
	}
	if dial == nil || len(cfg.Endpoints) == 0 && !cfg.Discover || cfg.Discover && primary == nil ||
		cfg.MinHealthy < 1 || cfg.ProbeTimeout < 0 || cfg.ProbeTimeout > 2*time.Second ||
		(cfg.Source != SourceSecondsBehind && cfg.Source != SourceHeartbeat) {
		return nil, errConfig
	}
	names := map[string]bool{}
	addresses := map[string]bool{}
	hosts := map[string]bool{}
	for _, ep := range cfg.Endpoints {
		hosts[strings.ToLower(ep.Host)] = true
	}
	for _, ep := range cfg.Endpoints {
		if !label.MatchString(ep.Name) || hosts[strings.ToLower(ep.Name)] || !validAddress(ep) || names[ep.Name] || addresses[address(ep)] {
			return nil, errConfig
		}
		names[ep.Name] = true
		addresses[address(ep)] = true
	}
	cfg.Endpoints = append([]Endpoint(nil), cfg.Endpoints...)
	p := &prober{cfg: cfg, dial: dial, primary: primary}
	if cfg.Source == SourceHeartbeat {
		parts := strings.Split(cfg.HeartbeatTable, ".")
		if len(parts) > 2 {
			return nil, errConfig
		}
		for i, part := range parts {
			if !identifier.MatchString(part) {
				return nil, errConfig
			}
			parts[i] = "`" + part + "`"
		}
		p.heartbeatSQL = "SELECT TIMESTAMPDIFF(MICROSECOND, ts, UTC_TIMESTAMP(6)) FROM " + strings.Join(parts, ".") + " WHERE server_id = ?"
	}
	return p, nil
}

func validAddress(ep Endpoint) bool {
	return strings.TrimSpace(ep.Host) != "" && ep.Port > 0 && ep.Port <= 65535
}
func address(ep Endpoint) string {
	return net.JoinHostPort(strings.ToLower(ep.Host), strconv.Itoa(ep.Port))
}

func (p *prober) Close() error { p.closed.Store(true); return nil }

func failure(ctx context.Context, err error) State {
	var timeout net.Error
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout() {
		return StateTimeout
	}
	return StateUnreachable
}

func commands(ctx context.Context, conn *sql.Conn) (string, string, State) {
	var version string
	if err := conn.QueryRowContext(ctx, "SELECT @@version").Scan(&version); err != nil {
		return "", "", failure(ctx, err)
	}
	discovery, status, err := replicastatus.Commands(version)
	if err != nil {
		return "", "", StateUnknown
	}
	return discovery, status, StateOK
}

// Probe samples every endpoint anew. An individual failure invalidates the
// entire snapshot even when the minimum healthy count has already been met.
func (p *prober) Probe(ctx context.Context) (Snapshot, error) {
	snap := Snapshot{ObservedAt: time.Now(), Reason: StateUnknown}
	if p.closed.Load() {
		return snap, errors.New("replication prober closed")
	}
	if err := ctx.Err(); err != nil {
		return snap, err
	}
	endpoints := p.cfg.Endpoints
	if p.cfg.Discover {
		var state State
		endpoints, state = p.discover(ctx)
		if state != StateOK {
			snap.Reason = state
			return snap, ctx.Err()
		}
	}
	snap.Samples = make([]Sample, len(endpoints))
	var wg sync.WaitGroup
	for i, ep := range endpoints {
		wg.Add(1)
		go func() { defer wg.Done(); snap.Samples[i] = p.sample(ctx, ep) }()
	}
	wg.Wait()
	healthy := 0
	for _, s := range snap.Samples {
		if s.State != StateOK {
			snap.Reason = s.State
			continue
		}
		healthy++
		snap.Max = max(snap.Max, s.Lag)
	}
	snap.Healthy = healthy == len(endpoints) && healthy >= p.cfg.MinHealthy && ctx.Err() == nil
	if snap.Healthy {
		snap.Reason = StateOK
	}
	return snap, ctx.Err()
}

func (p *prober) sample(parent context.Context, ep Endpoint) Sample {
	ctx, cancel := context.WithTimeout(parent, p.cfg.ProbeTimeout)
	defer cancel()
	s := Sample{Endpoint: ep.Name, ObservedAt: time.Now()}
	conn, err := p.dial(ctx, ep)
	if err != nil || conn == nil {
		s.State = failure(ctx, err)
		return s
	}
	defer conn.Close()
	_, stmt, state := commands(ctx, conn)
	if state != StateOK {
		s.State = state
		return s
	}
	rows, err := conn.QueryContext(ctx, stmt)
	if err != nil {
		s.State = failure(ctx, err)
		return s
	}
	heartbeat := p.cfg.Source == SourceHeartbeat
	lag, ids, err := replicastatus.Read(rows, p.cfg.Channel, heartbeat)
	if err != nil {
		s.State = State(err.Error()) // Read returns only fixed replication states.
		if ctx.Err() != nil {
			s.State = failure(ctx, ctx.Err())
		}
		return s
	}
	if heartbeat {
		lag = 0
		for _, id := range ids {
			var us sql.NullInt64
			err := conn.QueryRowContext(ctx, p.heartbeatSQL, id).Scan(&us)
			if errors.Is(err, sql.ErrNoRows) || err == nil && !us.Valid {
				s.State = StateNullLag
				return s
			}
			if err != nil {
				s.State = failure(ctx, err)
				return s
			}
			if us.Int64 < 0 || us.Int64 > math.MaxInt64/int64(time.Microsecond) {
				s.State = StateUnknown
				return s
			}
			lag = max(lag, time.Duration(us.Int64)*time.Microsecond)
		}
	}
	if err := ctx.Err(); err != nil {
		s.State = failure(ctx, err)
		return s
	}
	s.Lag = lag
	s.State = StateOK
	return s
}
