package periodic

import (
	"context"
	"time"
)

type obStatementKey struct{}

// PartitionStatementV1 names only the two tagged driver calls. No SQL,
// connection, cursor or transaction identifier is exposed.
func (OBEngine) PartitionStatementV1(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	kind, _ := ctx.Value(obStatementKey{}).(string)
	return kind
}

// The writer owns these measurements until it publishes its turn. Only the
// coordinator invokes OnPhaseTiming. Skipped checks do not contribute zeros.
type obPrepareTiming struct {
	start   time.Time
	step    int
	elapsed [len(prepareNames)]time.Duration
	seen    [len(prepareNames)]bool
}

const (
	prepCatalog = iota
	prepIsolation
	prepBegin
	prepPin
	prepBinding
	prepSession
	prepTable
	prepSafety
	prepRecheck
)

var prepareNames = [...]string{
	prepCatalog: "prepare_catalog", prepIsolation: "prepare_isolation",
	prepBegin: "prepare_begin", prepPin: "prepare_pin", prepBinding: "prepare_binding",
	prepSession: "prepare_session", prepTable: "prepare_table", prepSafety: "prepare_safety",
	prepRecheck: "prepare_recheck",
}

func (s *obPrepareTiming) enter(step int) {
	if s == nil {
		return
	}
	now := time.Now()
	s.finish(now)
	s.start, s.step = now, step
	s.seen[step] = true
}

func (s *obPrepareTiming) finish(now time.Time) {
	if !s.start.IsZero() {
		s.elapsed[s.step] += now.Sub(s.start)
		s.start = time.Time{}
	}
}

func (r *obRun) reportPreparation(s *obPrepareTiming) {
	for i, ok := range s.seen {
		if ok {
			r.observePhase(prepareNames[i], s.elapsed[i])
		}
	}
}
