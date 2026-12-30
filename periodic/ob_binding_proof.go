package periodic

import (
	"database/sql"
	"time"
)

// OBPartitionDiagnosticV2 extends V1 with an owned, bounded proof snapshot.
// Timing and proof maps may be retained. Budget diagnostics have nil proof.
// No identifier or raw marker is exported. See doc/ob-binding-proof.md.
type OBPartitionDiagnosticV2 = func(point, reason string, batch, slot, deadlineSlot int, registered bool, timings map[string]time.Duration, proof map[string]string)

// SetPartitionDiagnosticV2 is mutually exclusive with SetPartitionDiagnosticV1.
func (r *obRun) SetPartitionDiagnosticV2(fn OBPartitionDiagnosticV2) bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if fn == nil || r.control.started.Load() || r.diagnostic != nil || r.diagnosticV2 != nil || !r.req.IndependentPartitions {
		return false
	}
	r.diagnosticV2 = fn
	return true
}

type obMarkerProof struct{ value, name, source, flags, modified string }
type obBindingProof struct {
	marker                                 obMarkerProof
	state, isolation, backend, transaction string
	previous, cache, clear                 string
}

func classifyOBMarker(name string, value sql.NullString, source, modified, flags string) obMarkerProof {
	match := func(ok bool) string {
		if ok {
			return "match"
		}
		return "mismatch"
	}
	m := obMarkerProof{name: match(name == "ob_proxy_set_trx_executed"), source: match(source == "sys var"), flags: match(flags == "&& invisible && session_scope && readonly"), modified: "other"}
	switch {
	case !value.Valid:
		m.value = "missing"
	case value.String == "0":
		m.value = "zero"
	case value.String == "1":
		m.value = "one"
	default:
		m.value = "other"
	}
	if modified == "cold modified vars" {
		m.modified = "cold"
	}
	return m
}

func compareOB(hasBaseline, same bool) string {
	if !hasBaseline {
		return "no_baseline"
	}
	if same {
		return "same"
	}
	return "changed"
}

func (p *obBindingProof) observe(b obTxBinding, backend, txID uint64, level sql.IsolationLevel) {
	p.marker = b.marker
	if !b.observed {
		return
	}
	p.state = compareOB(true, b.expectedState)
	p.isolation = compareOB(level != sql.LevelDefault, level == b.isolation)
	p.backend = compareOB(backend != 0, backend == b.backend)
	p.transaction = compareOB(txID != 0, txID == b.txID)
}

func (p obBindingProof) fields() map[string]string {
	fallback := func(s, d string) string {
		if s == "" {
			return d
		}
		return s
	}
	return map[string]string{
		"version": "2", "value": fallback(p.marker.value, "unread"),
		"name": fallback(p.marker.name, "unknown"), "source": fallback(p.marker.source, "unknown"),
		"flags": fallback(p.marker.flags, "unknown"), "modified": fallback(p.marker.modified, "unread"),
		"state": fallback(p.state, "unavailable"), "isolation": fallback(p.isolation, "unavailable"),
		"backend": fallback(p.backend, "unavailable"), "transaction": fallback(p.transaction, "unavailable"),
		"previous": fallback(p.previous, "unavailable"), "cache": fallback(p.cache, "unchecked"), "clear": fallback(p.clear, "unknown"),
	}
}
