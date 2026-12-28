package periodic

import (
	"strconv"
	"time"
)

const (
	UnixSeconds      = "unix-seconds-v1"
	UnixMilliseconds = "unix-milliseconds-v1"
	MySQLUnixVersion = "mysql.time.unix.v1"
)

func (t Target) unixClock() bool { return t.TimeRule == UnixSeconds || t.TimeRule == UnixMilliseconds }

func (s Spec) mysqlVersion() string {
	if s.Strategy == MySQLPrimary && s.BoundedScan {
		return MySQLBoundedVersion
	}
	if s.Strategy == MySQLTime && s.Target.unixClock() {
		return MySQLUnixVersion
	}
	return string(s.Strategy)
}

func (s Spec) unixCutoff() int64 {
	if s.Target.TimeRule == UnixMilliseconds {
		return s.CutoffUTC.UnixMilli()
	}
	return s.CutoffUTC.Unix()
}

func (p Plan) mysqlPredicate() (string, []any, error) {
	where, args, err := p.boundFilters()
	if err != nil {
		return "", nil, err
	}
	col := quoted(p.Time.Name)
	if p.Spec.Target.unixClock() {
		return col + " > 0 AND " + col + " < ?" + where, append([]any{p.Spec.unixCutoff()}, args...), nil
	}
	if p.dateClock() {
		return col + " < ?" + where, append([]any{p.dateBoundary().Format(time.DateOnly)}, args...), nil
	}
	return col + " < ?" + where, append([]any{p.wall(p.Spec.CutoffUTC)}, args...), nil
}

// A numeric cursor has one canonical, positive decimal representation.
// Both the plan digest and the cursor bind the unit, including on resume.
func (p Plan) unixCursor(c Cursor) (int64, error) {
	n, err := strconv.ParseInt(c.UnixTime, 10, 64)
	if !c.TimeUTC.IsZero() || c.TimeRule != p.Spec.Target.TimeRule || err != nil || n <= 0 || n >= p.Spec.unixCutoff() || strconv.FormatInt(n, 10) != c.UnixTime {
		return 0, ErrCursor
	}
	return n, nil
}

// The PRIMARY scanner supplies a single []byte; time pages always
// supply the complete [][]byte in PRIMARY order.
func (p Plan) mysqlCandidate(key any, value any) (Cursor, error) {
	var keys [][]byte
	switch k := key.(type) {
	case []byte:
		keys = [][]byte{k}
	case [][]byte:
		keys = k
	default:
		return Cursor{}, ErrCandidate
	}
	if len(keys) != len(p.PK) {
		return Cursor{}, ErrCandidate
	}
	c := Cursor{Key: keys}
	if p.Spec.Target.unixClock() {
		c.TimeRule = p.Spec.Target.TimeRule
		switch v := value.(type) {
		case []byte:
			c.UnixTime = string(v)
		case string:
			c.UnixTime = v
		case int64:
			c.UnixTime = strconv.FormatInt(v, 10)
		case uint64:
			c.UnixTime = strconv.FormatUint(v, 10)
		default:
			return Cursor{}, ErrCandidate
		}
	} else {
		stamp, err := p.readClock(value)
		if err != nil {
			return Cursor{}, err
		}
		c.TimeUTC = stamp
		for i, col := range p.PK {
			if col.Name == p.Time.Name {
				c.Key[i] = []byte(p.clockLiteral(stamp))
			}
		}
	}
	if validateCursor(p, c) != nil {
		return Cursor{}, ErrCandidate
	}
	return c, nil
}

func (p Plan) mysqlAfter(c Cursor) any {
	if p.Spec.Target.unixClock() {
		n, _ := p.unixCursor(c)
		return n
	}
	return p.clockLiteral(c.TimeUTC)
}

func (s Spec) validFraction() bool {
	if s.Target.TimeRule == UnixMilliseconds {
		return s.CutoffUTC.Nanosecond()%int(time.Millisecond) == 0
	}
	return s.CutoffUTC.Nanosecond() == 0
}
