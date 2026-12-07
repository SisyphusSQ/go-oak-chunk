package replication

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
)

// Discovery reuses configured labels for known addresses. Labels for discovered
// replicas come from numeric server IDs, never the reported hostname.
func (p *prober) discover(parent context.Context) ([]Endpoint, State) {
	ctx, cancel := context.WithTimeout(parent, p.cfg.ProbeTimeout)
	defer cancel()
	stmt, _, state := commands(ctx, p.primary)
	if state != StateOK {
		return nil, state
	}
	rows, err := p.primary.QueryContext(ctx, stmt)
	if err != nil {
		return nil, failure(ctx, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, failure(ctx, err)
	}
	idx := map[string]int{}
	for i, name := range cols {
		idx[strings.ToLower(name)] = i
	}
	host, h := idx["host"]
	port, r := idx["port"]
	id, d := idx["server_id"]
	if !h || !r || !d {
		return nil, StateColumnMissing
	}
	endpoints := append([]Endpoint(nil), p.cfg.Endpoints...)
	addresses := map[string]bool{}
	names := map[string]bool{}
	for _, ep := range endpoints {
		addresses[address(ep)] = true
		names[ep.Name] = true
	}
	vals := make([]sql.RawBytes, len(cols))
	dest := make([]any, len(cols))
	for i := range vals {
		dest[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, failure(ctx, err)
		}
		n, err := strconv.Atoi(string(vals[port]))
		if err != nil {
			return nil, StateUnknown
		}
		server, err := strconv.ParseUint(string(vals[id]), 10, 32)
		if err != nil || server == 0 {
			return nil, StateUnknown
		}
		ep := Endpoint{Name: "replica-" + strconv.FormatUint(server, 10), Host: string(vals[host]), Port: n}
		if !validAddress(ep) {
			return nil, StateUnknown
		}
		key := address(ep)
		if addresses[key] {
			continue
		}
		if names[ep.Name] {
			return nil, StateUnknown
		}
		addresses[key] = true
		names[ep.Name] = true
		endpoints = append(endpoints, ep)
	}
	if err := rows.Err(); err != nil {
		return nil, failure(ctx, err)
	}
	if len(endpoints) == 0 {
		return nil, StateNotReplica
	}
	return endpoints, StateOK
}
