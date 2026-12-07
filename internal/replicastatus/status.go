// Package replicastatus reads MySQL replication status without exposing driver errors.
package replicastatus

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var versionPattern = regexp.MustCompile(`^([0-9]+)\.([0-9]+)\.([0-9]+)(?:[-+].*)?$`)

// Commands returns the discovery and status statements supported by this MySQL release.
func Commands(version string) (string, string, error) {
	parts := versionPattern.FindStringSubmatch(version)
	if len(parts) == 0 {
		return "", "", errors.New("unknown")
	}
	var v [3]int
	for i := range v {
		n, err := strconv.Atoi(parts[i+1])
		if err != nil {
			return "", "", errors.New("unknown")
		}
		v[i] = n
	}
	if v[0] > 8 || v[0] == 8 && (v[1] > 0 || v[2] >= 22) {
		return "SHOW REPLICAS", "SHOW REPLICA STATUS", nil
	}
	return "SHOW SLAVE HOSTS", "SHOW SLAVE STATUS", nil
}

// Read consumes and closes rows, validating all selected channels even for heartbeat probes.
func Read(rows *sql.Rows, channel string, needSourceID bool) (time.Duration, []uint32, error) {
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return 0, nil, readFailure(err)
	}
	idx := make(map[string]int, len(cols))
	for i, name := range cols {
		idx[strings.ToLower(name)] = i
	}
	find := func(names ...string) int {
		for _, name := range names {
			if i, ok := idx[name]; ok {
				return i
			}
		}
		return -1
	}
	lag := find("seconds_behind_source", "seconds_behind_master")
	io := find("replica_io_running", "slave_io_running")
	sqlThread := find("replica_sql_running", "slave_sql_running")
	ch := find("channel_name")
	id := find("source_server_id", "master_server_id")
	var maxLag time.Duration
	var ids []uint32
	matched := false
	values := make([]sql.RawBytes, len(cols))
	dest := make([]any, len(cols))
	for i := range values {
		dest[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return 0, nil, readFailure(err)
		}
		if channel != "" {
			if ch < 0 {
				return 0, nil, errors.New("column_missing")
			}
			if string(values[ch]) != channel {
				continue
			}
		}
		matched = true
		if lag < 0 || io < 0 || sqlThread < 0 || needSourceID && id < 0 {
			return 0, nil, errors.New("column_missing")
		}
		if !strings.EqualFold(string(values[io]), "Yes") {
			return 0, nil, errors.New("io_stopped")
		}
		if !strings.EqualFold(string(values[sqlThread]), "Yes") {
			return 0, nil, errors.New("sql_stopped")
		}
		if values[lag] == nil {
			return 0, nil, errors.New("null_lag")
		}
		seconds, err := strconv.ParseUint(string(values[lag]), 10, 63)
		if err != nil || seconds > math.MaxInt64/uint64(time.Second) {
			return 0, nil, errors.New("unknown")
		}
		maxLag = max(maxLag, time.Duration(seconds)*time.Second)
		if needSourceID {
			n, err := strconv.ParseUint(string(values[id]), 10, 32)
			if err != nil || n == 0 {
				return 0, nil, errors.New("unknown")
			}
			ids = append(ids, uint32(n))
		}
	}
	if err := rows.Err(); err != nil {
		return 0, nil, readFailure(err)
	}
	if !matched {
		return 0, nil, errors.New("not_replica")
	}
	return maxLag, ids, nil
}

// A driver may time out while reading a later row, before the context expires.
func readFailure(err error) error {
	var timeout net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout() {
		return errors.New("timeout")
	}
	return errors.New("unreachable")
}
