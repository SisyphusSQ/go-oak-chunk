package periodic

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestBoundedScanOptIn(t *testing.T) {
	s := planTestSpec()
	s.BoundedScan = true
	if !errors.Is(validateSpec(s), ErrPlan) {
		t.Fatal("admitted bounded time route")
	}
	s.Strategy = MySQLPrimary
	if err := validateSpecFor(s, MySQLPrimary); err != nil || s.mysqlVersion() != MySQLBoundedVersion {
		t.Fatal("bounded spec", err)
	}
	s.ForceIndex = "tenant_ts"
	if !errors.Is(validateSpecFor(s, MySQLPrimary), ErrPlan) {
		t.Fatal("admitted forced index")
	}
	for _, index := range [][]string{{"tenant", "ts"}, {"tenant", "ts", "id"}, {"region", "tenant", "ts", "id"}} {
		prefix, ok := scanPrefix(s, index, "id")
		if !ok || !slices.Contains(prefix, "tenant") {
			t.Fatal("prefix", index)
		}
	}
	for _, index := range [][]string{nil, {"ts"}, {"region", "ts"}, {"tenant", "ts", "other"}, {"tenant", "id", "ts"}, {"tenant", "TENANT", "ts"}, {"tenant", "ts", "ts"}, {"tenant", "a", "b", "c", "ts"}} {
		if _, ok := scanPrefix(s, index, "id"); ok {
			t.Fatal("invalid prefix", index)
		}
	}
}

func TestBoundedPositionBinding(t *testing.T) {
	pk := Column{Name: "id", SQLType: "varchar(36)", MaxBytes: 144, Collation: "utf8mb4_0900_ai_ci"}
	stamp := Column{Name: "ts", SQLType: "datetime(3)", Precision: 3}
	p := Plan{Digest: strings.Repeat("d", 64), Time: stamp, ScanOrder: []Column{pk, stamp}}
	high := scanToken(p.Digest, [][]byte{[]byte("z"), []byte("2026-01-01 00:00:00")})
	parts := [][]byte{{}, []byte("2025-01-01 00:00:00.123")}
	after := p.scanPosition(high, parts)
	args, err := p.scanArgs(high, after)
	if err != nil || args[0] != "" || !ValidBoundedPosition(p.Digest, high, after) || !ValidBoundedPosition(p.Digest, high, high) {
		t.Fatal("cannot restore", err)
	}
	if ValidBoundedPosition(p.Digest, after, high) || ValidBoundedPosition("other", high, after) || ValidBoundedPosition(p.Digest, high, after+" ") || ValidBoundedPosition(p.Digest, "", after) {
		t.Fatal("unbound checkpoint")
	}
	for _, bad := range [][][]byte{{nil, parts[1]}, {[]byte(strings.Repeat("x", 37)), parts[1]}, {parts[0], []byte("2025-01-01 00:00:00.123456")}, {parts[0]}, {parts[0], []byte("invalid")}} {
		if _, err := p.scanArgs(high, p.scanPosition(high, bad)); !errors.Is(err, ErrCursor) {
			t.Fatal("invalid key accepted", err)
		}
	}
}
