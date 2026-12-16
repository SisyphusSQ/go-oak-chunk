package periodic

import (
	"time"
)

// Empty TimeRule is the original UTC protocol. The rule is part of the
// physical session binding as well as the serialized, signed plan.
const (
	BeijingCalendar    = "beijing-calendar-v1"
	Beijing            = "beijing-v1"
	BeijingUTCDatetime = "beijing-utc-datetime-v1"
)

var beijingZone = time.FixedZone("Asia/Shanghai", 8*3600)

func (t Target) temporalZone() string {
	switch t.TimeRule {
	case "":
		return "+00:00"
	case Beijing, BeijingUTCDatetime, BeijingCalendar:
		return "+08:00"
	default:
		return ""
	}
}

func (t Target) acceptsZone(zone string) bool {
	return zone != "" && zone == t.temporalZone()
}

// DATETIME can hold a business UTC wall value even on a +08:00 connection.
// TIMESTAMP is always presented by the server in the verified session zone.
func (p Plan) columnLocation() *time.Location {
	if p.Spec.Target.TimeRule == "" || p.Spec.Target.TimeRule == BeijingUTCDatetime && planBaseType(p.Time.SQLType) == "datetime" {
		return time.UTC
	}
	return beijingZone
}
func (p Plan) wall(t time.Time) string {
	return t.In(p.columnLocation()).Format("2006-01-02 15:04:05.999999")
}
func (p Plan) readClock(value any) (time.Time, error) {
	if p.Spec.Target.TimeRule == "" {
		return pageTimestamp(value)
	}
	if v, ok := value.(time.Time); ok {
		_, offset := v.Zone()
		if v.IsZero() || (offset != 8*3600 && !(offset == 0 && p.Spec.Target.TimeRule == BeijingUTCDatetime && planBaseType(p.Time.SQLType) == "datetime")) {
			return time.Time{}, ErrCandidate
		}
		value = v.Format("2006-01-02 15:04:05.999999")
	}
	raw, err := pageTimestamp(value)
	if err != nil {
		return time.Time{}, err
	}
	return time.Date(raw.Year(), raw.Month(), raw.Day(), raw.Hour(), raw.Minute(), raw.Second(), raw.Nanosecond(), p.columnLocation()).UTC(), nil
}

func (p Plan) boundFilters() (string, []any, error) {
	return buildFilterSQL(p.Spec.Filters, p.Spec.TimeColumn, p.columnLocation())
}

// Calendar values have no time zone. Compare parsed ISO dates as wall
// fields, including values with a time suffix on the final retained day.
func (p Plan) dateBoundary() time.Time {
	y, m, d := p.Spec.CutoffUTC.In(p.columnLocation()).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}
