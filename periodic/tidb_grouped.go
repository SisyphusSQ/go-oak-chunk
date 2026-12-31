package periodic

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"
)

// A grouped checkpoint is either the final admitted row of a page or an
// exhausted group. Its ordinal also fences newly appearing groups on resume.
// Component tags distinguish SQL NULL from an empty string in every encoding.
type tidbPosition struct {
	ordinal            int
	lastPreview        bool              // only for this discovery, never encoded in a checkpoint
	emptyPreview       bool              // the first date ruled out the entire group in this seek
	probeDate          sql.NullString    // positive-only preview probe, never encoded
	fullPreview        time.Duration     // only the unsplit preview page, never encoded
	unorderedCount     bool              // one fresh existence check only, never encoded
	checkedConcurrency bool              // same pinned preview, never encoded
	seekSplit          sql.NullString    // upper bound of one open gap, never encoded
	seekBudget         time.Duration     // one strict execution seek, never encoded
	pageBudget         time.Duration     // one witnessed successor page, never encoded
	fields             [4]sql.NullString // group, date, first suffix, second suffix
	id                 []byte
}

func (pos tidbPosition) cursor() Cursor {
	phase := "row/"
	if pos.id == nil {
		phase = "end/"
	}
	key := [][]byte{[]byte(phase + strconv.Itoa(pos.ordinal))}
	for _, field := range pos.fields {
		v := []byte{0}
		if field.Valid {
			v = append([]byte{1}, field.String...)
		}
		key = append(key, v)
	}
	if pos.id == nil {
		key = append(key, []byte{0})
	} else {
		key = append(key, pos.id)
	}
	return Cursor{Key: key}
}

func validGroupValue(c TiDBGroupColumn, v sql.NullString) bool {
	if !v.Valid {
		return c.Nullable
	}
	if v.String == "" {
		return true
	}
	_, err := pageKey(c.Column, []byte(v.String))
	return err == nil
}

func (p TiDBPlan) decodePosition(c Cursor) (tidbPosition, error) {
	var pos tidbPosition
	if len(c.Key) != 6 || p.Spec.TiDBScan == nil || (!p.datePrefix() && len(p.GroupColumns) != 4) {
		return pos, ErrCursor
	}
	if p.datePrefix() && (string(c.Key[3]) != "\x00" || string(c.Key[4]) != "\x00") {
		return pos, ErrCursor
	}
	phase, num, _ := strings.Cut(string(c.Key[0]), "/")
	n, err := strconv.Atoi(num)
	if err != nil || n < 1 || n > p.Spec.TiDBScan.MaxGroups || strconv.Itoa(n) != num {
		return pos, ErrCursor
	}
	pos.ordinal = n
	offset := 0
	if p.UsesDateIndex() {
		// Reuse the signed date/handle encoding with a fixed absent group.
		// This single range has no per-group end checkpoints.
		if n != 1 || phase != "row" || string(c.Key[1]) != "\x00" {
			return pos, ErrCursor
		}
		offset = 1
	}
	for j, col := range p.GroupColumns {
		i := j + offset
		part := c.Key[i+1]
		if len(part) == 0 || part[0] > 1 || part[0] == 0 && len(part) != 1 {
			return pos, ErrCursor
		}
		v := sql.NullString{String: string(part[1:]), Valid: part[0] == 1}
		if phase == "end" && i > 0 {
			if v.Valid {
				return pos, ErrCursor
			}
		} else if !validGroupValue(col, v) {
			return pos, ErrCursor
		}
		pos.fields[i] = v
	}
	if !pos.fields[0].Valid && n != 1 {
		return pos, ErrCursor
	}
	if phase == "end" && string(c.Key[5]) == "\x00" {
		return pos, nil
	}
	if phase != "row" {
		return pos, ErrCursor
	}
	pos.id = c.Key[5]
	if _, err = tidbValues(p.Plan, [][]byte{pos.id}); err != nil {
		return pos, ErrCursor
	}
	if cmp, ok := tidbCompare(p.Plan, [][]byte{pos.id}, p.HighKey); !ok || cmp > 0 {
		return pos, ErrCursor
	}
	if p.DateWindow != nil && !p.DateWindow.contains(pos.fields[1].String) {
		return pos, ErrCursor
	}
	if valid, err := tidbEligibleDate(pos.fields[1], p.Plan); err != nil || !valid {
		return pos, ErrCursor
	}
	return pos, nil
}

type tidbGroupQuery struct {
	stmt  string
	args  []any
	lower string // expected first EXPLAIN range, including its open/closed bound
}

func (p TiDBPlan) groupSource() string {
	return pageTable(p.Plan) + " FORCE INDEX (" + quoted(p.Index) + ")"
}

// Group admission and every structural recheck require the same binary
// PAD SPACE semantics. Preserve raw bytes in SQL parameters and receipts.
func tidbOrderKey(v sql.NullString) string {
	return strings.TrimRight(v.String, " ")
}

func tidbRangeValue(v sql.NullString) string {
	if !v.Valid {
		return "NULL"
	}
	return strconv.Quote(tidbOrderKey(v))
}

// A short simple value keeps the two EXPLAIN bounds unambiguous.
// Parameters always carry the actual value. No group need be trusted.
func (p TiDBPlan) groupHint() sql.NullString {
	return p.simpleGroup(p.highGroup)
}

func (p TiDBPlan) simpleGroup(v sql.NullString) sql.NullString {
	if !p.datePrefix() || len(p.GroupColumns) != 2 {
		return sql.NullString{}
	}
	return simpleGroupValue(p.GroupColumns[0], v)
}

func simpleGroupValue(column TiDBGroupColumn, v sql.NullString) sql.NullString {
	if !v.Valid || len(v.String) == 0 || len(v.String) > 128 || !validGroupValue(column, v) {
		return sql.NullString{}
	}
	for _, r := range v.String {
		if !(r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return sql.NullString{}
		}
	}
	return v
}

type tidbProbeSeed struct {
	sql.NullString
	prefixOnly bool
}

// A seed can bound the first non-NULL seek or one strict successor.
// Each seek checks the open gap before visiting the split itself.
func (p TiDBPlan) groupSeek(ctx context.Context, q mysqlQuery, l *tidbLimiter, prev *tidbPosition, null bool, timeout string, withDate, withHandle bool) (tidbGroupQuery, tidbProbeSeed, error) {
	col := quoted(p.Prefix[0])
	fields := col
	if withDate {
		fields += ", " + quoted(p.Time.Name)
	}
	order := " ORDER BY " + fields + " LIMIT 1"
	if withHandle {
		// The clustered handle is covered. Ordering by it could require
		// a sort when the index has columns after the date.
		fields += ", " + quoted(p.PK[0].Name)
	}
	start := "SELECT /*+ MAX_EXECUTION_TIME(" + timeout + ") */ " + fields + " FROM " + p.groupSource() + " WHERE " + col
	pred, lower, args := " >= ?", `["",`, []any{""}
	if null {
		pred, lower, args = " IS NULL", "[NULL,", nil
	} else if prev != nil && prev.fields[0].Valid {
		pred, lower, args = " > ?", "("+p.groupLiteral(prev.fields[0])+",", []any{p.groupBound(prev.fields[0]).String}
		if split := p.simpleGroup(prev.seekSplit); !withDate && split.Valid && p.groupOrder(prev.fields[0]) < p.groupOrder(split) {
			gap := tidbGroupQuery{
				stmt:  start + pred + " AND " + col + " < ?" + order,
				args:  []any{args[0], split.String},
				lower: lower + p.groupLiteral(split) + ")",
			}
			if err := gap.explainRange(ctx, q, l, p, true); !errors.Is(err, errTiDBIndexPlan) {
				return gap, tidbProbeSeed{NullString: split, prefixOnly: true}, err
			}
		}
	} else if first := p.simpleGroup(p.firstGroup); first.Valid && !p.dateOnly {
		// A previous first group is never a lower bound. Look for every
		// earlier value, then probe this group and all of its successors.
		head := tidbGroupQuery{
			stmt:  start + " >= ? AND " + col + " < ?" + order,
			args:  []any{"", first.String},
			lower: `["",` + p.groupLiteral(first) + ")",
		}
		if err := head.explainRange(ctx, q, l, p, true); !errors.Is(err, errTiDBIndexPlan) {
			return head, tidbProbeSeed{NullString: first, prefixOnly: true}, err
		}
	}
	if seed := p.groupHint(); seed.Valid && !null && (prev == nil || !prev.fields[0].Valid) {
		// Only a verified pair of ranges can replace the ordinary first
		// seek. A failed read is never retried here.
		literal := p.groupLiteral(seed)
		rest := tidbGroupQuery{
			stmt:  start + " >= ? AND " + col + " <> ?" + order,
			args:  []any{"", seed.String},
			lower: `["",` + literal + "), (" + literal + ",+inf]",
		}
		if err := rest.explainRange(ctx, q, l, p, true); !errors.Is(err, errTiDBIndexPlan) {
			return rest, tidbProbeSeed{NullString: seed}, err
		}
	}
	query := tidbGroupQuery{start + pred + order, args, lower}
	return query, tidbProbeSeed{}, query.explainRange(ctx, q, l, p, false)
}

func (p TiDBPlan) nextGroup(ctx context.Context, q mysqlQuery, l *tidbLimiter, prev *tidbPosition, preview *TiDBPreview, witness *tidbPosition) (*tidbPosition, error) {
	if p.UsesDateIndex() {
		if prev != nil {
			return nil, nil
		}
		return &tidbPosition{ordinal: 1}, nil
	}
	pos := tidbPosition{ordinal: 1}
	if prev != nil {
		pos.ordinal = prev.ordinal + 1
	}
	// IS NOT NULL alone can become IndexFullScan in TiDB. Empty string is
	// the least non-null value for the admitted varchar collations.
	for null := prev == nil && p.GroupColumns[0].Nullable; ; null = false {
		hint := "3000"
		limit := l.statement
		if d := l.config.GroupReadTimeout; d > 0 {
			hint = strconv.FormatInt(d.Milliseconds(), 10)
			limit = min(limit, d)
			if preview != nil {
				limit = d
			}
		}
		withDate := preview != nil && preview.ProbeGroupDate && p.datePrefix()
		withHandle := withDate && witness != nil && witness.id == nil && prev != nil && prev.fields[0].Valid
		// countGroups opens the witness only after matching the first
		// split. A miss must not extend subsequent seeks.
		first := withDate && preview.ExtendFirstGroupSeek && !null && (prev == nil || !prev.fields[0].Valid)
		progress := withHandle && preview.ExtendProgressSeek && prev.ordinal == 1
		seekHint, seekLimit := hint, limit
		if first || progress {
			seekLimit = preview.FirstGroupReadTimeout
			seekHint = strconv.FormatInt(seekLimit.Milliseconds(), 10)
		} else if withDate && preview.UseProgressTailBudget && preview.UseRemainingGroupBudget &&
			witness != nil && witness.id != nil && witness.ordinal >= 2 && prev != nil && prev.ordinal >= witness.ordinal {
			// The eligible row proves existence only. Still visit every group
			// and check the group cap, within the original discovery deadline.
			if end, ok := ctx.Deadline(); ok {
				d := min(preview.FirstGroupReadTimeout, time.Until(end).Truncate(100*time.Millisecond))
				if d > limit {
					seekLimit, seekHint = d, strconv.FormatInt(d.Milliseconds(), 10)
				}
			}
		} else if preview == nil && prev != nil && prev.seekBudget > limit {
			seekLimit = prev.seekBudget
			seekHint = strconv.FormatInt(seekLimit.Milliseconds(), 10)
		}
		query, seed, err := p.groupSeek(ctx, q, l, prev, null, seekHint, withDate, withHandle)
		if withDate && errors.Is(err, errTiDBIndexPlan) {
			// Only an unsuitable EXPLAIN can fall back. Never mask a read error.
			withDate, withHandle = false, false
			seekLimit = limit
			query, seed, err = p.groupSeek(ctx, q, l, prev, null, hint, false, false)
		}
		if err != nil {
			return nil, err
		}
		found := false
		err = l.doWithin(ctx, false, seekLimit, func(op context.Context) (int, error) {
			var value, first sql.NullString
			var id []byte
			dest := []any{&value}
			if withDate {
				dest = append(dest, &first)
			}
			if withHandle {
				dest = append(dest, &id)
			}
			err := q.QueryRowContext(op, query.stmt, query.args...).Scan(dest...)
			if err == sql.ErrNoRows {
				if seed.Valid {
					pos.fields[0], found, pos.lastPreview = seed.NullString, true, preview != nil && !seed.prefixOnly
					l.stats.Groups++
				}
				return 0, nil
			}
			if err != nil || value.Valid == null || !validGroupValue(p.GroupColumns[0], value) {
				return 0, sessionError(op, ErrCandidate)
			}
			if prev != nil && prev.fields[0].Valid && p.groupOrder(value) <= p.groupOrder(prev.fields[0]) {
				return 1, ErrCandidate
			}
			observed := value
			if seed.Valid {
				// An earlier value wins. A vanished seed yields at most
				// an empty range before the normal strict successor.
				switch strings.Compare(p.groupOrder(value), p.groupOrder(seed.NullString)) {
				case 0:
					return 1, ErrCandidate
				case 1:
					if seed.prefixOnly {
						return 1, ErrCandidate
					}
					value = seed.NullString
				}
			}
			// The ordered seek covers all handles. If its minimum date is
			// already outside the cutoff, the high-key subset is empty too.
			// A substituted seed has no such evidence. NULL and malformed
			// values still require the ordinary bounded page and its checks.
			if first.Valid && observed == value && first.String >= tidbCutoff(p.Plan) {
				eligible, err := tidbEligibleDate(first, p.Plan)
				pos.emptyPreview = err == nil && !eligible
			}
			pos.fields[0], found = value, true
			if withHandle {
				if err := p.observeSuccessor(witness, pos, first, id); err != nil {
					return 1, err
				}
			}
			l.stats.Groups++
			return 1, nil
		})
		if err != nil {
			return nil, err
		}
		if found {
			if pos.ordinal > l.config.MaxGroups {
				return nil, errTiDBGroups
			}
			return &pos, nil
		}
		if !null {
			return nil, nil
		}
	}
}

// A seek has no date or handle predicate. Apply both before reusing it.
// A malformed date inside the filter must never yield a successful hit.
func (p TiDBPlan) observeSuccessor(witness *tidbPosition, pos tidbPosition, date sql.NullString, id []byte) error {
	key := [][]byte{id}
	if _, err := tidbValues(p.Plan, key); err != nil || len(p.HighKey) != 1 {
		return ErrCandidate
	}
	cmp, ok := tidbCompare(p.Plan, key, p.HighKey)
	if !ok || cmp > 0 || !date.Valid || date.String >= tidbCutoff(p.Plan) {
		return nil
	}
	eligible, err := tidbEligibleDate(date, p.Plan)
	if err != nil || !eligible {
		return err
	}
	*witness = pos
	witness.fields[1], witness.id = date, id
	return nil
}

func groupComparison(column string, value sql.NullString, greater bool) (string, []any) {
	if !value.Valid {
		if greater {
			return quoted(column) + " IS NOT NULL", nil
		}
		return quoted(column) + " IS NULL", nil
	}
	op := " = ?"
	if greater {
		op = " > ?"
	}
	return quoted(column) + op, []any{value.String}
}

func (p TiDBPlan) groupQuery(pos tidbPosition, limit int) (tidbGroupQuery, error) {
	high, err := tidbValues(p.Plan, p.HighKey)
	if err != nil {
		return tidbGroupQuery{}, err
	}
	if p.UsesDateIndex() {
		return p.dateIndexQuery(pos, limit, high[0]), nil
	}
	if p.datePrefix() {
		return p.datePageQuery(pos, limit, high[0], true), nil
	}
	id := quoted(p.PK[0].Name)
	order := quoted(p.Prefix[1]) + ", " + quoted(p.Prefix[2]) + ", " + quoted(p.Prefix[3]) + ", " + id
	cutoff := quoted(p.Time.Name) + " < ?"
	group, args := groupComparison(p.Prefix[0], pos.fields[0], false)
	pred := group + " AND " + cutoff
	groupBound := tidbRangeValue(pos.fields[0])
	lower := "[" + groupBound + " -inf," + groupBound + " " + strconv.Quote(tidbCutoff(p.Plan)) + ")"
	args = append(args, tidbCutoff(p.Plan))
	if pos.id != nil {
		// Keep the entire equality prefix inside *each* OR branch. Factoring
		// it out can leave a date-only range and a residual cursor filter.
		// Equality to an already validated cursor date implies dt < cutoff.
		var branches []string
		args = nil
		var bound []string
		for i := 1; i <= 4; i++ {
			var terms []string
			for j := 0; j < i; j++ {
				eq, values := groupComparison(p.Prefix[j], pos.fields[j], false)
				terms = append(terms, eq)
				args = append(args, values...)
			}
			if i == 4 {
				v, err := pageKey(p.PK[0], pos.id)
				if err != nil {
					return tidbGroupQuery{}, err
				}
				terms = append(terms, id+" > ?")
				args = append(args, v)
			} else {
				gt, values := groupComparison(p.Prefix[i], pos.fields[i], true)
				terms = append(terms, gt)
				args = append(args, values...)
				if i == 1 {
					terms = append(terms, cutoff)
					args = append(args, tidbCutoff(p.Plan))
				}
			}
			branches = append(branches, "("+strings.Join(terms, " AND ")+")")
			bound = append(bound, tidbRangeValue(pos.fields[i-1]))
		}
		pred = "(" + strings.Join(branches, " OR ") + ")"
		lower = "(" + strings.Join(bound, " ") + " " + string(pos.id) + ","
	}
	stmt := "SELECT /*+ MAX_EXECUTION_TIME(3000) */ " + order + " FROM " + p.groupSource() + " WHERE " + pred + " AND " + id + " <= ? ORDER BY " + order + " LIMIT ?"
	return tidbGroupQuery{stmt, append(args, high[0], int64(limit)), lower}, nil
}

func (s tidbGroupQuery) explain(ctx context.Context, q mysqlQuery, l *tidbLimiter, p TiDBPlan) error {
	return s.explainRange(ctx, q, l, p, p.UsesDateIndex() || p.DateWindow != nil)
}

func (s tidbGroupQuery) explainRange(ctx context.Context, q mysqlQuery, l *tidbLimiter, p TiDBPlan, exact bool) error {
	return s.explainScan(ctx, q, l, p, exact, tidbOrderForward)
}

type tidbScanOrder uint8

const (
	tidbOrderForward tidbScanOrder = iota
	tidbOrderReverse
	tidbOrderNone
)

func (s tidbGroupQuery) explainScan(ctx context.Context, q mysqlQuery, l *tidbLimiter, p TiDBPlan, exact bool, mode tidbScanOrder) error {
	expectedOrder := "keep order:true"
	if mode == tidbOrderNone {
		expectedOrder = "keep order:false"
	}
	if mode > tidbOrderNone || !exact && mode != tidbOrderForward {
		return errTiDBIndexPlan
	}
	return l.do(ctx, true, func(op context.Context) (int, error) {
		rows, err := q.QueryContext(op, "EXPLAIN "+s.stmt, s.args...)
		if err != nil {
			if l != nil {
				l.lastServerErr = directServerErrorNumber(err)
			}
			return 0, sessionError(op, ErrCandidate)
		}
		defer rows.Close()
		cols, err := rows.Columns()
		id, access, info := slices.Index(cols, "id"), slices.Index(cols, "access object"), slices.Index(cols, "operator info")
		if err != nil || id < 0 || access < 0 || info < 0 {
			return 0, ErrCandidate
		}
		dest := make([]any, len(cols))
		v := make([]sql.NullString, len(cols))
		for i := range v {
			dest[i] = &v[i]
		}
		expected := "table:" + p.Spec.Target.Table + ", index:" + p.Index + "(" + strings.Join(p.Prefix, ", ") + ")"
		scans, limits := 0, 0
		valid := true
		for n := 0; rows.Next(); n++ {
			if n >= 32 || rows.Scan(dest...) != nil {
				return 0, ErrCandidate
			}
			name := strings.TrimLeft(v[id].String, " ┌├└─│")
			opName, _, _ := strings.Cut(name, "_")
			switch opName {
			case "IndexReader", "Projection", "Selection":
			case "Limit":
				limits++
			case "IndexRangeScan":
				scans++
				desc := v[info].String
				order := strings.LastIndex(desc, ", keep order:")
				if exact && (order < 0 || desc[:order] != "range:"+s.lower) {
					valid = false
				}
				if v[access].String != expected || !strings.HasPrefix(desc, "range:"+s.lower) || order < 0 || strings.SplitN(desc[order+2:], ",", 2)[0] != expectedOrder {
					valid = false
				} else if mode == tidbOrderReverse {
					const prefix = ", keep order:true, desc"
					if desc[order:] != prefix && !strings.HasPrefix(desc[order:], prefix+", ") {
						valid = false
					}
				} else if strings.Contains(desc[order:], ", desc") {
					valid = false
				}
			default:
				valid = false
			}
		}
		if rows.Err() != nil || rows.Close() != nil {
			return 0, sessionError(op, ErrCandidate)
		}
		if !valid || scans != 1 || limits == 0 {
			return 0, errTiDBIndexPlan
		}
		return 0, nil
	})
}

func (p *TiDBPlan) groupPage(ctx context.Context, q mysqlQuery, l *tidbLimiter, pos tidbPosition, limit int, preview bool) ([]Cursor, error) {
	if !preview && p.firstRead > tidbProbedGroupReadLimit {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, p.previewDeadline.Add(tidbProbedGroupReadLimit))
		defer cancel()
	}
	probe := pos.probeDate
	pos.probeDate = sql.NullString{}
	query, err := p.groupQuery(pos, limit)
	if err != nil {
		return nil, err
	}
	if err = query.explain(ctx, q, l, *p); err != nil {
		return nil, err
	}
	if preview && pos.emptyPreview && pos.id == nil {
		return nil, nil
	}
	if preview && probe.Valid && pos.id == nil && pos.ordinal == 1 && limit == 1 && p.datePrefix() && (!p.UsesDateIndex() || p.firstRead > 0) {
		// Check the ordinary first-page plan above even on a hit. Only
		// an ineligible probe plan or a clean miss can use the full page.
		tail := pos
		tail.probeDate = probe
		page, err := p.previewDateSubset(ctx, q, l, tail)
		if err != nil || len(page) != 0 {
			p.probeHit = err == nil && len(page) == 1 && (p.UsesDateIndex() || p.firstGroup.Valid && pos.fields[0] == p.firstGroup)
			return page, err
		}
	}
	if preview && pos.unorderedCount && l.countScanReady() && !probe.Valid && limit == 1 && pos.id == nil && pos.ordinal == 1 && (pos.lastPreview || p.UsesDateIndex()) {
		query, err = p.singleCountQuery(ctx, q, l, pos, query)
		if err != nil {
			return nil, err
		}
	}
	return p.readGroupPage(ctx, q, l, pos, limit, preview, query)
}

func (p TiDBPlan) previewDateSubset(ctx context.Context, q mysqlQuery, l *tidbLimiter, tail tidbPosition) ([]Cursor, error) {
	subset, err := p.groupQuery(tail, 1)
	if err != nil {
		return nil, err
	}
	if err = subset.explainRange(ctx, q, l, p, true); errors.Is(err, errTiDBIndexPlan) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return p.readGroupPage(ctx, q, l, tail, 1, true, subset)
}

func (p TiDBPlan) readGroupPage(ctx context.Context, q mysqlQuery, l *tidbLimiter, pos tidbPosition, limit int, preview bool, query tidbGroupQuery) ([]Cursor, error) {
	var page []Cursor
	budget := l.statement
	if d := p.firstPageReadTimeout(pos); d > 0 {
		budget = min(budget, d)
		if preview || d > 5*time.Second && l.statement == 5*time.Second {
			budget = d
		}
	}
	err := l.doWithin(ctx, false, budget, func(op context.Context) (int, error) {
		rows, err := q.QueryContext(op, query.stmt, query.args...)
		if err != nil {
			if l != nil {
				l.lastServerErr = directServerErrorNumber(err)
			}
			return 0, sessionError(op, ErrCandidate)
		}
		defer rows.Close()
		seen := make(map[string]bool)
		prev := pos
		for rows.Next() {
			cur := pos
			cur.id = nil
			var scanErr error
			if p.datePrefix() {
				scanErr = rows.Scan(&cur.fields[1], &cur.id)
			} else {
				scanErr = rows.Scan(&cur.fields[1], &cur.fields[2], &cur.fields[3], &cur.id)
			}
			if scanErr != nil || len(page) >= limit || seen[string(cur.id)] || p.datePrefix() && string(cur.id) == string(pos.id) {
				return len(page), ErrCandidate
			}
			seen[string(cur.id)] = true
			if ok, err := tidbEligibleDate(cur.fields[1], p.Plan); err != nil {
				return len(page), err
			} else if !ok || pos.probeDate.Valid && cur.fields[1].String < pos.probeDate.String {
				return len(page), ErrCandidate
			}
			key := cur.cursor()
			if _, err := p.decodePosition(key); err != nil || !p.advances(prev, cur) {
				return len(page), ErrCandidate
			}
			page = append(page, key)
			prev = cur
		}
		if rows.Err() != nil || rows.Close() != nil {
			return len(page), sessionError(op, ErrCandidate)
		}
		return len(page), nil
	})
	return page, err
}

// The database supplies collation-aware successors. Check decoded rows
// independently against NULL-first, binary PAD SPACE order and the handle.
func (p TiDBPlan) advances(prev, cur tidbPosition) bool {
	if prev.id == nil {
		return true
	}
	if p.datePrefix() {
		return cur.fields[1].String >= prev.fields[1].String
	}
	for i := 1; i < 4; i++ {
		a, b := prev.fields[i], cur.fields[i]
		if a.Valid != b.Valid {
			return !a.Valid
		}
		left, right := tidbOrderKey(a), tidbOrderKey(b)
		if left != right {
			return left < right
		}
	}
	cmp, ok := tidbCompare(p.Plan, [][]byte{prev.id}, [][]byte{cur.id})
	return ok && cmp < 0
}

const tidbProbedGroupReadLimit = 12 * time.Second

// A probe can hit after a long deleted prefix. The first full read still
// starts at the very beginning. Spend the allowance at most once, even if
// a later lock conflict releases the batch without advancing the cursor.
func (r *tidbRun) groupReadPlan(ctx context.Context, pos tidbPosition) TiDBPlan {
	p := r.plan
	r.plan.probeHit = false
	const budget = tidbProbedGroupReadLimit
	end, bounded := ctx.Deadline()
	match := p.firstGroup.Valid && pos.fields[0] == p.firstGroup
	if p.UsesDateIndex() {
		match = p.continued && !pos.fields[0].Valid
	}
	if p.probeHit && pos.ordinal == 1 && pos.id == nil && match && (!bounded || time.Until(end) >= budget) {
		p.firstRead = budget
		// Only spend unused preview time. Both options share the same
		// hard deadline in groupPage, including EXPLAIN and pacing.
		if p.continued && (!p.UsesDateIndex() || r.extendFirst) {
			left := time.Until(p.previewDeadline)
			if bounded {
				left = min(left, time.Until(end)-budget)
			}
			switch {
			case r.extendFirst && left >= 6*time.Second:
				p.firstRead = budget + 6*time.Second
			case left >= 2*time.Second:
				p.firstRead = budget + 2*time.Second
			}
		}
	}
	return p
}

func (r *tidbRun) readGroup(ctx context.Context, after *Cursor, limit int) ([]Cursor, error) {
	p := r.plan
	var pos *tidbPosition
	if after != nil {
		current, err := p.decodePosition(*after)
		if err != nil {
			return nil, err
		}
		pos = &current
	}
	if pos == nil || pos.id == nil {
		next, err := r.seekNextGroup(ctx, after, pos)
		if err != nil {
			return nil, err
		}
		if next == nil {
			op, cancel := context.WithTimeout(ctx, r.req.Remaining.Statement)
			defer cancel()
			_, err = r.engine.recheck(op, r.conn, r.req.Writer, p)
			return nil, err
		}
		pos = next
	}
	if p.probeHit {
		p = r.groupReadPlan(ctx, *pos)
	}
	if pos.pageBudget > 0 {
		// Account for pacing and EXPLAIN as well as the one nonlocking page.
		start := time.Now()
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, pos.pageBudget)
		defer cancel()
		defer func() { r.successors.charge(time.Since(start)) }()
	}
	page, err := r.orderedGroupPage(ctx, p, *pos, after, min(limit, p.Spec.TiDBScan.PageRows))
	if err != nil || len(page) > 0 {
		return page, err
	}
	if p.UsesDateIndex() {
		op, cancel := context.WithTimeout(ctx, r.req.Remaining.Statement)
		defer cancel()
		_, err = r.engine.recheck(op, r.conn, r.req.Writer, p)
		return nil, err
	}
	// Group exhaustion advances only via an authorized zero-row receipt.
	r.scanOnly = true
	ended := tidbPosition{ordinal: pos.ordinal}
	ended.fields[0] = pos.fields[0]
	return []Cursor{ended.cursor()}, nil
}
