package periodic

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

func obSource(p OBPlan, part string) string {
	table := pageTable(p.Plan)
	if part != "" {
		table += " PARTITION (" + quoted(part) + ")"
	}
	return table
}

func obReadSQL(ctx context.Context, body string) string {
	deadline, _ := ctx.Deadline()
	us := max(int64(1), time.Until(deadline).Microseconds())
	return fmt.Sprintf("SELECT /*+ PARALLEL(1) QUERY_TIMEOUT(%d) */ ", us) + body
}

var (
	obQuoted    = regexp.MustCompile(`'(?:[^'\\]|\\.|'')*'`)
	obSingle    = regexp.MustCompile(`\bpartitions\(p[0-9]+\)`)
	obSubSingle = regexp.MustCompile(`\bpartitions\(p[0-9]+sp[0-9]+\)`)
	obLimited   = regexp.MustCompile(`\blimit\((\?|[0-9]+)\)`)
)

// Inspect operator rows, not filter text, and require an ordered scan of the
// chosen physical access path with a LIMIT below any aggregate.
func obExplain(ctx context.Context, q mysqlQuery, p OBPlan, body string, args []any, count bool) error {
	rows, err := q.QueryContext(ctx, "EXPLAIN "+obReadSQL(ctx, body), args...)
	if err != nil {
		return ErrStructure
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil || len(cols) != 1 || !strings.EqualFold(cols[0], "query plan") {
		return ErrStructure
	}
	var b strings.Builder
	for i := 0; rows.Next(); i++ {
		var line string
		if i >= 128 || rows.Scan(&line) != nil || b.Len()+len(line) > 1<<20 {
			return ErrStructure
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	if rows.Err() != nil || rows.Close() != nil {
		return ErrStructure
	}
	text := obQuoted.ReplaceAllString(b.String(), "''")
	if p.GlobalIndex {
		if !strings.Contains(text, "is_global_index=true") || strings.Contains(text, "is_global_index=false") {
			return ErrStructure
		}
	} else if strings.Contains(text, "is_global_index=true") {
		return ErrStructure
	}
	partitioned := p.Spec.Strategy == OBPartition && !p.GlobalIndex
	header, scan, aggregate, limited := false, false, false, false
	n := 0
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "|") {
			continue
		}
		f := strings.Split(line, "|")
		if len(f) != 7 || f[6] != "" || scan {
			return ErrStructure
		}
		for i := range f {
			f[i] = strings.TrimSpace(f[i])
		}
		if f[1] == "ID" && !header && f[2] == "OPERATOR" && f[3] == "NAME" && f[4] == "EST.ROWS" {
			header = true
			continue
		}
		if !header || f[1] != strconv.Itoa(n) || n >= 32 {
			return ErrStructure
		}
		n++
		kind := strings.TrimLeft(f[2], " \t│├└─+-")
		switch kind {
		case "EXCHANGE IN REMOTE", "EXCHANGE OUT REMOTE":
			if !partitioned {
				return ErrStructure
			}
		case "SCALAR GROUP BY":
			if !count || aggregate || limited {
				return ErrStructure
			}
			aggregate = true
		case "SUBPLAN SCAN":
			if !aggregate {
				return ErrStructure
			}
		case "FILTER", "PROJECT":
		case "LIMIT":
			limited = true
		case "TABLE RANGE SCAN", "TABLE FULL SCAN":
			scan = true
			if partitioned {
				single := obSingle
				if p.Subpartitioned {
					single = obSubSingle
				}
				if kind != "TABLE RANGE SCAN" || f[3] != p.Spec.Target.Table+"("+p.Index+")" || !single.MatchString(text) || strings.Count(text, "partitions(") != 1 {
					return ErrStructure
				}
			} else if p.Spec.Strategy == OBTime || p.GlobalIndex {
				if kind != "TABLE RANGE SCAN" || f[3] != p.Spec.Target.Table+"("+p.Index+")" {
					return ErrStructure
				}
				if strings.Contains(text, "partitions(") && (strings.Count(text, "partitions(") != 1 || !obSingle.MatchString(text)) {
					return ErrStructure
				}
			} else if f[3] != p.Spec.Target.Table || !count && (!strings.Contains(text, "range_key(["+p.Spec.Target.Table+"."+p.PK[0].Name+"])") || !strings.Contains(text, "is_index_back=false") || strings.Contains(text, "is_index_back=true")) {
				return ErrStructure
			}
		default:
			return ErrStructure
		}
	}
	if !scan || aggregate != count || !limited && !obLimited.MatchString(text) {
		return ErrStructure
	}
	return nil
}

func obTuple(n int) string { return "(?" + strings.Repeat(",?", n-1) + ")" }

// The durable key is in PRIMARY ordinal order. A time column that is part of
// the PK is selected only once and must agree with the checkpoint timestamp.
func obKeys(p OBPlan, c Cursor) ([]any, error) {
	if len(c.Key) != len(p.PK) || len(c.Key) == 0 || p.Time.Precision < 0 || p.Time.Precision > 6 {
		return nil, ErrCursor
	}
	if p.Spec.Target.unixClock() {
		if _, err := p.unixCursor(c); err != nil {
			return nil, err
		}
	} else if p.dateClock() {
		if c.TimeRule != "" || c.UnixTime != "" || !validBound(c.TimeUTC) ||
			c.TimeUTC.Hour() != 0 || c.TimeUTC.Minute() != 0 || c.TimeUTC.Second() != 0 || c.TimeUTC.Nanosecond() != 0 ||
			!c.TimeUTC.Before(p.dateBoundary()) {
			return nil, ErrCursor
		}
	} else {
		units := [...]int{1e9, 1e8, 1e7, 1e6, 1e5, 1e4, 1e3}
		if c.TimeRule != "" || c.UnixTime != "" || !validBound(c.TimeUTC) || !c.TimeUTC.Before(p.Spec.CutoffUTC) || c.TimeUTC.Nanosecond()%units[p.Time.Precision] != 0 {
			return nil, ErrCursor
		}
	}
	vals := make([]any, len(c.Key))
	for i, col := range p.PK {
		if col.Name == p.Time.Name {
			if p.Spec.Target.unixClock() {
				if string(c.Key[i]) != c.UnixTime {
					return nil, ErrCursor
				}
				v, err := pageKey(col, c.Key[i])
				if err != nil {
					return nil, err
				}
				vals[i] = v
			} else {
				if string(c.Key[i]) != p.clockLiteral(c.TimeUTC) {
					return nil, ErrCursor
				}
				vals[i] = string(c.Key[i])
			}
		} else {
			v, err := pageKey(col, c.Key[i])
			if err != nil {
				return nil, err
			}
			vals[i] = v
		}
	}
	return vals, nil
}

func obSelect(p OBPlan, part string, after *Cursor, limit int) (string, []any, error) {
	if limit < 1 || len(p.PK) == 0 ||
		p.Spec.Strategy == OBPartition && p.Tablets[part] <= 0 ||
		(p.Spec.Strategy == OBPrimary || p.Spec.Strategy == OBTime || p.GlobalIndex) && part != "" ||
		p.Spec.Strategy == OBTime && p.Tablets[""] <= 0 {
		return "", nil, ErrCursor
	}
	pred, args, err := p.mysqlPredicate()
	if err != nil {
		return "", nil, err
	}
	clock := quoted(p.Time.Name)
	names := []string{clock}
	var prior []any
	if after != nil {
		if after.Partition != part {
			return "", nil, ErrCursor
		}
		prior, err = obKeys(p, *after)
		if err != nil {
			return "", nil, err
		}
	}
	tuple := []any{}
	orderCols := []string{clock}
	if after != nil && (part != "" || p.Spec.Strategy == OBTime || p.GlobalIndex) {
		tuple = append(tuple, p.mysqlAfter(*after))
	}
	for i, col := range p.PK {
		if col.Name != p.Time.Name {
			names = append(names, quoted(col.Name))
			if p.Spec.Strategy == OBTime {
				if mysqlOrderPart(col.Name, p.Time.Name, p.Prefix) {
					orderCols = append(orderCols, quoted(col.Name))
					if after != nil {
						tuple = append(tuple, prior[i])
					}
				}
			} else if after != nil {
				tuple = append(tuple, prior[i])
			}
		}
	}
	order := strings.Join(names, ",")
	if p.Spec.Strategy == OBTime {
		order = strings.Join(orderCols, ",")
	} else if part == "" && !p.GlobalIndex {
		order = quoted(p.PK[0].Name)
	}
	body := strings.Join(names, ",") + " FROM " + obSource(p, part) + " FORCE INDEX (" + quoted(p.Index) + ") WHERE " + pred
	if after != nil {
		if len(tuple) == 1 {
			body += " AND " + order + " > ?"
		} else {
			body += " AND (" + order + ") > " + obTuple(len(tuple))
		}
		args = append(args, tuple...)
	}
	return body + " ORDER BY " + order + " LIMIT ?", append(args, limit), nil
}

func obAdvances(p OBPlan, prev, c Cursor) bool {
	if p.Spec.Strategy == OBPartition || p.Spec.Strategy == OBTime {
		if p.Spec.Target.unixClock() {
			a, errA := p.unixCursor(prev)
			b, errB := p.unixCursor(c)
			if errA != nil || errB != nil {
				return false
			}
			if a != b {
				return b > a
			}
		} else if !prev.TimeUTC.Equal(c.TimeUTC) {
			return c.TimeUTC.After(prev.TimeUTC)
		}
	}
	for i, col := range p.PK {
		if p.Spec.Strategy == OBTime && !mysqlOrderPart(col.Name, p.Time.Name, p.Prefix) {
			continue
		}
		if col.Name != p.Time.Name && !bytes.Equal(prev.Key[i], c.Key[i]) {
			return pageAdvances(col, Cursor{Key: prev.Key[i:]}, Cursor{Key: c.Key[i:]})
		}
	}
	return false
}

func obReadPage(ctx context.Context, c *sql.Conn, p OBPlan, part string, after *Cursor, limit int) ([]Cursor, error) {
	return obReadPageWithExplain(ctx, c, p, part, after, limit, true)
}

func obReadPageWithExplain(ctx context.Context, c *sql.Conn, p OBPlan, part string, after *Cursor, limit int, verifyExplain bool) ([]Cursor, error) {
	body, args, err := obSelect(p, part, after, limit)
	if err != nil {
		return nil, err
	}
	if verifyExplain {
		if err = obExplain(ctx, c, p, body, args, false); err != nil {
			return nil, sessionError(ctx, err)
		}
	}
	rows, err := c.QueryContext(ctx, obReadSQL(ctx, body), args...)
	if err != nil {
		return nil, sessionError(ctx, ErrCandidate)
	}
	defer rows.Close()
	seen := make(map[string]bool, limit)
	var page []Cursor
	for rows.Next() {
		var stamp any
		row := Cursor{Partition: part, Key: make([][]byte, len(p.PK))}
		dest := []any{&stamp}
		for i, col := range p.PK {
			if col.Name != p.Time.Name {
				dest = append(dest, &row.Key[i])
			}
		}
		if len(page) >= limit || rows.Scan(dest...) != nil {
			return nil, ErrCandidate
		}
		if p.Spec.Target.unixClock() {
			row.TimeRule = p.Spec.Target.TimeRule
			switch v := stamp.(type) {
			case []byte:
				row.UnixTime = string(v)
			case string:
				row.UnixTime = v
			case int64:
				row.UnixTime = strconv.FormatInt(v, 10)
			case uint64:
				row.UnixTime = strconv.FormatUint(v, 10)
			default:
				return nil, ErrCandidate
			}
			for i, col := range p.PK {
				if col.Name == p.Time.Name {
					row.Key[i] = []byte(row.UnixTime)
				}
			}
		} else {
			row.TimeUTC, err = p.readClock(stamp)
			if err != nil {
				return nil, err
			}
			for i, col := range p.PK {
				if col.Name == p.Time.Name {
					row.Key[i] = []byte(p.clockLiteral(row.TimeUTC))
				}
			}
		}
		if _, err := obKeys(p, row); err != nil || after != nil && !obAdvances(p, *after, row) {
			return nil, ErrCandidate
		}
		digest, err := planHash(row.Key)
		if err != nil || seen[digest] {
			return nil, ErrCandidate
		}
		seen[digest] = true
		page = append(page, row)
		after = &page[len(page)-1]
	}
	if rows.Err() != nil || rows.Close() != nil {
		return nil, sessionError(ctx, ErrCandidate)
	}
	return page, nil
}

func obDelete(p OBPlan, part string, page []Cursor, w Window) (string, []any, error) {
	if len(page) == 0 || len(page) > 1000 || len(p.PK) == 0 {
		return "", nil, ErrCandidate
	}
	pred, args, err := p.mysqlPredicate()
	if err != nil {
		return "", nil, err
	}
	names := make([]string, len(p.PK))
	for i, c := range p.PK {
		names[i] = quoted(c.Name)
	}
	pk, tuple := names[0], "?"
	if len(names) > 1 {
		pk = "(" + strings.Join(names, ",") + ")"
		tuple = obTuple(len(names))
	}
	body := "DELETE /*+ PARALLEL(1) */ FROM " + obSource(p, part) + " WHERE " + pred + " AND " + pk + " IN (" + tuple + strings.Repeat(","+tuple, len(page)-1) + ")"
	for _, row := range page {
		vals, err := obKeys(p, row)
		if err != nil || row.Partition != part {
			return "", nil, ErrCandidate
		}
		args = append(args, vals...)
	}
	if !w.Unlimited {
		body += " AND UTC_TIMESTAMP(6) >= ? AND UTC_TIMESTAMP(6) < ?"
		args = append(args, pageWindowBound(w.Start), pageWindowBound(w.End))
	}
	if part == "" {
		body += " LIMIT ?"
		args = append(args, len(page))
	}
	if len(args) > 65535 {
		return "", nil, ErrBudget
	}
	return body, args, nil
}
