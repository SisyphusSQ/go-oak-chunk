package periodic

import (
	"context"
	"time"
)

// TiDBHistory is scheduling progress, never proof that an interval remains
// empty. The controller publishes it only after a successful run.
type TiDBHistory struct {
	Before    string
	ColdFirst bool
	// Narrow retries the same frontier one day at a time after a timeout.
	Narrow bool
}

// TiDBDateWindow restricts both the approved read and every restored page.
// Before is exclusive. An empty Start is the last, open-ended historical band.
type TiDBDateWindow struct {
	Start, Before string
	Next          TiDBHistory
}

func (w TiDBDateWindow) contains(date string) bool {
	return date >= w.Start && date < w.Before
}

func (w TiDBDateWindow) valid(p TiDBPlan) bool {
	if !p.datePrefix() || (!p.UsesDateIndex() && len(p.GroupColumns) != 2) || !tidbISO(p.Plan) || len(p.Spec.Filters) != 0 ||
		w.Before > tidbCutoff(p.Plan) || w.Start >= w.Before || w.Next.Before > tidbCutoff(p.Plan) {
		return false
	}
	for _, v := range []string{w.Start, w.Before, w.Next.Before} {
		if v != "" {
			if _, err := time.Parse(time.DateOnly, v); err != nil {
				return false
			}
		}
	}
	return true
}

// Anchor the cold frontier to an absolute date, not today's offset. New days
// cannot push a previously promised interval out of the rotation. Older bands
// grow geometrically, with a final unbounded tail and a fresh sweep thereafter.
func (h TiDBHistory) windows(cut time.Time) (hot, cold TiDBDateWindow) {
	recent := cut.AddDate(0, 0, -1)
	upper, err := time.Parse(time.DateOnly, h.Before)
	if err != nil || upper.After(recent) {
		upper = recent
	}
	before := upper.Format(time.DateOnly)
	hot = TiDBDateWindow{Start: recent.Format(time.DateOnly), Before: cut.Format(time.DateOnly), Next: TiDBHistory{Before: before, ColdFirst: true, Narrow: h.Narrow}}
	cold.Before = before
	age := int(cut.Sub(upper).Hours() / 24)
	days := 14
	for threshold := 365; threshold <= age && threshold < 3650; threshold *= 2 {
		days *= 2
	}
	if h.Narrow {
		days = 1
	}
	if (age < 3650 || h.Narrow) && upper.Year() > 1 {
		cold.Start = upper.AddDate(0, 0, -days).Format(time.DateOnly)
	}
	cold.Next.Before = cold.Start
	return hot, cold
}

// Prefer the recent day after a cold hit and vice versa. A positive cold
// probe cannot move the frontier: revisit it until a fresh probe finds no
// rows. In particular a row budget or stopped writer never closes a band.
func (h TiDBHistory) selectWindow(cut time.Time, probe func(TiDBDateWindow) (bool, error)) (TiDBDateWindow, bool, error) {
	hot, cold := h.windows(cut)
	if !h.ColdFirst {
		if hit, err := probe(hot); hit || err != nil {
			return hot, hit, err
		}
	}
	if hit, err := probe(cold); hit || err != nil {
		cold.Next = TiDBHistory{Before: cold.Before, Narrow: h.Narrow}
		return cold, hit, err
	}
	if h.ColdFirst {
		hot.Next = cold.Next
		if hit, err := probe(hot); hit || err != nil {
			return hot, hit, err
		}
	}
	return cold, false, nil
}

func (p *TiDBPlan) countDateWindow(ctx context.Context, q mysqlQuery, l *tidbLimiter, groups []tidbPosition, h TiDBHistory) error {
	if len(groups) == 0 {
		p.Count.State = "exact"
		return nil
	}
	// Ignore transient shortcuts here. A hit must verify both the first
	// and continuation access paths against this exact interval.
	window, hit, err := h.selectWindow(p.dateBoundary(), func(w TiDBDateWindow) (bool, error) {
		candidate := *p
		if w.Before == tidbCutoff(p.Plan) {
			l.noteCountProbe("recent_date")
		} else {
			l.noteCountProbe("history_range")
		}
		candidate.DateWindow = &w
		if !w.valid(candidate) {
			return false, ErrPlan
		}
		for i, src := range groups {
			pos := tidbPosition{ordinal: i + 1}
			pos.fields[0] = src.fields[0]
			page, err := candidate.groupPage(ctx, q, l, pos, 1, true)
			if err != nil {
				return false, err
			}
			if len(page) == 0 {
				continue
			}
			last, err := candidate.decodePosition(page[0])
			if err != nil {
				return false, err
			}
			cont, err := candidate.groupQuery(last, l.config.PageRows)
			if err != nil {
				return false, err
			}
			return true, cont.explain(ctx, q, l, candidate)
		}
		return false, nil
	})
	if err != nil {
		return err
	}
	p.DateWindow = &window
	p.Count.State, p.Count.Rows = "window_empty", 0
	if hit {
		if len(groups) > 1 {
			p.rememberGroupBounds(groups)
		}
		p.Count.State, p.Count.Rows = "at_least", 1
	}
	return nil
}
