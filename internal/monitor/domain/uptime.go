package domain

import (
	"time"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
)

const day = 24 * time.Hour

// Retention of raw probes and of daily totals.
const (
	RawDays   = 14
	DailyDays = 400
)

// Counts are probe results added up over some time.
type Counts struct {
	Up       int64
	Down     int64
	Excluded int64
}

// Uptime is up ÷ (up + down) in percent. ok is false when there is no data,
// which is not the same as 100%.
func (c Counts) Uptime() (percent float64, ok bool) {
	if c.Up+c.Down == 0 {
		return 0, false
	}
	return 100 * float64(c.Up) / float64(c.Up+c.Down), true
}

// Status compares uptime with a target.
type Status string

// SLA statuses.
const (
	Met      Status = "met"
	Breached Status = "breached"
	NoData   Status = "no_data"
)

// Status compares the counts with an SLA target in percent.
func (c Counts) Status(target float64) Status {
	switch up, ok := c.Uptime(); {
	case !ok:
		return NoData
	case up >= target:
		return Met
	default:
		return Breached
	}
}

// Downtime is the time the down probes stand for.
func (c Counts) Downtime(interval time.Duration) time.Duration {
	return time.Duration(c.Down) * interval
}

// Month returns the calendar month (UTC) that contains t.
func Month(t time.Time) (from, to time.Time) {
	t = t.UTC()
	from = time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
	return from, from.AddDate(0, 1, 0)
}

// ErrorBudget is how much more downtime the target allows in the calendar
// month that contains now. It is negative when the budget is overspent.
func ErrorBudget(target float64, now time.Time, downThisMonth time.Duration) time.Duration {
	from, to := Month(now)
	return time.Duration((1-target/100)*float64(to.Sub(from))) - downThisMonth
}

// Range is a half-open span of time.
type Range struct{ From, To time.Time }

func span(from, to time.Time) Range {
	if !from.Before(to) {
		return Range{}
	}
	return Range{from, to}
}

// Window says where to find the counts for a span of time: whole days in the
// daily totals, the rest in the raw probes. The three ranges never overlap.
type Window struct {
	Range        // the span actually covered
	Daily  Range // whole days
	Before Range // raw, before the daily part
	After  Range // raw, after it
}

func startOfDay(t time.Time) time.Time { return t.UTC().Truncate(day) }

// NewWindow plans how to count from … to. rolledUntil is the first day that is
// not yet in the daily totals. Raw probes older than RawDays are gone, so a
// window that starts in the middle of such a day covers that whole day instead.
func NewWindow(from, to, now, rolledUntil time.Time) (Window, error) {
	if to.After(now) {
		to = now
	}
	if oldest := startOfDay(now).AddDate(0, 0, -DailyDays); from.Before(oldest) {
		from = oldest
	}
	if !from.Before(to) {
		return Window{}, apperr.Invalid("from", "must be before 'to' and in the past")
	}
	rolledUntil = startOfDay(rolledUntil)
	oldestRaw := startOfDay(now).AddDate(0, 0, -RawDays)
	first := startOfDay(from)
	if first.Before(from) {
		if from.Before(oldestRaw) && first.Before(rolledUntil) {
			from = first
		} else {
			first = first.Add(day)
		}
	}
	last := startOfDay(to)
	if last.Before(to) && to.Before(oldestRaw) && last.Before(rolledUntil) {
		last = last.Add(day)
		to = last
	}
	if last.After(rolledUntil) {
		last = rolledUntil
	}
	w := Window{Range: Range{from, to}, Daily: span(first, last)}
	if w.Daily == (Range{}) {
		w.Before = Range{from, to}
		return w, nil
	}
	w.Before, w.After = span(from, first), span(last, to)
	return w, nil
}
