package domain

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

type Freq string

const (
	FreqDaily   Freq = "DAILY"
	FreqWeekly  Freq = "WEEKLY"
	FreqMonthly Freq = "MONTHLY"
	FreqYearly  Freq = "YEARLY"
)

type RecurrenceFrom string

const (
	FromSchedule   RecurrenceFrom = "schedule"
	FromCompletion RecurrenceFrom = "completion"
)

type Recurrence struct {
	Freq       Freq
	Interval   int
	ByDay      []time.Weekday
	ByMonthDay []int
	Until      *time.Time
	Count      int
}

var ErrRecurrence = errors.New("некорректное правило повтора")

var weekdayCodes = map[string]time.Weekday{
	"MO": time.Monday, "TU": time.Tuesday, "WE": time.Wednesday, "TH": time.Thursday,
	"FR": time.Friday, "SA": time.Saturday, "SU": time.Sunday,
}

func weekdayCode(d time.Weekday) string {
	for k, v := range weekdayCodes {
		if v == d {
			return k
		}
	}
	return ""
}

func ParseRecurrence(s string) (*Recurrence, error) {
	s = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(s), "RRULE:"))
	if s == "" {
		return nil, nil
	}
	r := &Recurrence{Interval: 1}
	for _, part := range strings.Split(s, ";") {
		key, val, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrRecurrence, part)
		}
		switch strings.ToUpper(key) {
		case "FREQ":
			r.Freq = Freq(strings.ToUpper(val))
		case "INTERVAL":
			n, err := strconv.Atoi(val)
			if err != nil {
				return nil, fmt.Errorf("%w: INTERVAL", ErrRecurrence)
			}
			r.Interval = n
		case "BYDAY":
			for _, code := range strings.Split(val, ",") {
				d, ok := weekdayCodes[strings.ToUpper(code)]
				if !ok {
					return nil, fmt.Errorf("%w: день недели %q", ErrRecurrence, code)
				}
				if !slices.Contains(r.ByDay, d) {
					r.ByDay = append(r.ByDay, d)
				}
			}
		case "BYMONTHDAY":
			for _, v := range strings.Split(val, ",") {
				n, err := strconv.Atoi(v)
				if err != nil {
					return nil, fmt.Errorf("%w: BYMONTHDAY", ErrRecurrence)
				}
				if !slices.Contains(r.ByMonthDay, n) {
					r.ByMonthDay = append(r.ByMonthDay, n)
				}
			}
		case "UNTIL":
			t, err := time.Parse("20060102", val[:min(len(val), 8)])
			if err != nil {
				return nil, fmt.Errorf("%w: UNTIL", ErrRecurrence)
			}
			r.Until = &t
		case "COUNT":
			n, err := strconv.Atoi(val)
			if err != nil {
				return nil, fmt.Errorf("%w: COUNT", ErrRecurrence)
			}
			r.Count = n
		default:
			return nil, fmt.Errorf("%w: %s не поддерживается", ErrRecurrence, key)
		}
	}
	if err := r.Validate(); err != nil {
		return nil, err
	}
	slices.Sort(r.ByDay)
	slices.Sort(r.ByMonthDay)
	return r, nil
}

func (r *Recurrence) Validate() error {
	switch r.Freq {
	case FreqDaily, FreqWeekly, FreqMonthly, FreqYearly:
	default:
		return fmt.Errorf("%w: FREQ — DAILY, WEEKLY, MONTHLY или YEARLY", ErrRecurrence)
	}
	if r.Interval < 1 || r.Interval > 365 {
		return fmt.Errorf("%w: интервал — от 1 до 365", ErrRecurrence)
	}
	if len(r.ByDay) > 0 && r.Freq != FreqWeekly {
		return fmt.Errorf("%w: дни недели — только для еженедельного повтора", ErrRecurrence)
	}
	if len(r.ByMonthDay) > 0 && r.Freq != FreqMonthly {
		return fmt.Errorf("%w: числа месяца — только для ежемесячного повтора", ErrRecurrence)
	}
	for _, d := range r.ByMonthDay {
		if d < 1 || d > 31 {
			return fmt.Errorf("%w: число месяца — от 1 до 31", ErrRecurrence)
		}
	}
	if r.Count < 0 || r.Count > 1000 {
		return fmt.Errorf("%w: число повторений — до 1000", ErrRecurrence)
	}
	if r.Count > 0 && r.Until != nil {
		return fmt.Errorf("%w: либо дата окончания, либо число повторений", ErrRecurrence)
	}
	return nil
}

func (r *Recurrence) String() string {
	if r == nil {
		return ""
	}
	parts := []string{"FREQ=" + string(r.Freq)}
	if r.Interval > 1 {
		parts = append(parts, "INTERVAL="+strconv.Itoa(r.Interval))
	}
	if len(r.ByDay) > 0 {
		codes := make([]string, 0, len(r.ByDay))
		for _, d := range sortedWeekdays(r.ByDay) {
			codes = append(codes, weekdayCode(d))
		}
		parts = append(parts, "BYDAY="+strings.Join(codes, ","))
	}
	if len(r.ByMonthDay) > 0 {
		days := make([]string, 0, len(r.ByMonthDay))
		for _, d := range r.ByMonthDay {
			days = append(days, strconv.Itoa(d))
		}
		parts = append(parts, "BYMONTHDAY="+strings.Join(days, ","))
	}
	if r.Until != nil {
		parts = append(parts, "UNTIL="+r.Until.Format("20060102"))
	}
	if r.Count > 0 {
		parts = append(parts, "COUNT="+strconv.Itoa(r.Count))
	}
	return strings.Join(parts, ";")
}

func sortedWeekdays(days []time.Weekday) []time.Weekday {
	out := slices.Clone(days)
	slices.SortFunc(out, func(a, b time.Weekday) int { return isoWeekday(a) - isoWeekday(b) })
	return out
}

func isoWeekday(d time.Weekday) int {
	if d == time.Sunday {
		return 7
	}
	return int(d)
}

func civil(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }

func dayOf(t time.Time) time.Time { return civil(t.Year(), t.Month(), t.Day()) }

func daysIn(y int, m time.Month) int { return civil(y, m+1, 0).Day() }

func clampDay(y int, m time.Month, d int) time.Time {
	return civil(y, m, min(d, daysIn(y, m)))
}

func mondayOf(day time.Time) time.Time { return day.AddDate(0, 0, 1-isoWeekday(day.Weekday())) }

func monthsBetween(a, b time.Time) int {
	return (b.Year()-a.Year())*12 + int(b.Month()) - int(a.Month())
}

type NextOccurrenceInput struct {
	Rule      *Recurrence
	From      RecurrenceFrom
	Due       time.Time
	Anchor    *time.Time
	AllDay    bool
	Now       time.Time
	Loc       *time.Location
	DoneCount int
}

func NextOccurrence(in NextOccurrenceInput) (time.Time, bool) {
	r := in.Rule
	if r == nil {
		return time.Time{}, false
	}
	if r.Count > 0 && in.DoneCount+1 >= r.Count {
		return time.Time{}, false
	}
	loc := in.Loc
	if loc == nil {
		loc = time.UTC
	}
	dueLoc := loc
	if in.AllDay {
		dueLoc = time.UTC
	}
	dueLocal := in.Due.In(dueLoc)
	dueDay := dayOf(dueLocal)
	today := dayOf(in.Now.In(loc))

	var next time.Time
	if in.From == FromCompletion {
		next = step(today, r.Freq, r.Interval)
	} else {
		after := dueDay
		if today.After(after) {
			after = today
		}
		anchorDay := dueDay
		if in.Anchor != nil {
			anchorDay = dayOf(in.Anchor.In(dueLoc))
		}
		if anchorDay.After(after) {
			after = anchorDay
		}
		next = nextScheduled(r, anchorDay, after)
	}
	if next.IsZero() || (r.Until != nil && next.After(*r.Until)) {
		return time.Time{}, false
	}
	if in.AllDay {
		return next, true
	}
	return time.Date(next.Year(), next.Month(), next.Day(),
		dueLocal.Hour(), dueLocal.Minute(), dueLocal.Second(), 0, loc), true
}

func step(day time.Time, f Freq, n int) time.Time {
	switch f {
	case FreqDaily:
		return day.AddDate(0, 0, n)
	case FreqWeekly:
		return day.AddDate(0, 0, 7*n)
	case FreqMonthly:
		first := civil(day.Year(), day.Month(), 1).AddDate(0, n, 0)
		return clampDay(first.Year(), first.Month(), day.Day())
	default:
		return clampDay(day.Year()+n, day.Month(), day.Day())
	}
}

func nextScheduled(r *Recurrence, anchor, after time.Time) time.Time {
	switch r.Freq {
	case FreqDaily:
		days := int(after.Sub(anchor).Hours() / 24)
		k := days/r.Interval + 1
		return anchor.AddDate(0, 0, k*r.Interval)

	case FreqWeekly:
		days := r.ByDay
		if len(days) == 0 {
			days = []time.Weekday{anchor.Weekday()}
		}
		anchorWeek := mondayOf(anchor)
		for d := after.AddDate(0, 0, 1); d.Before(after.AddDate(0, 0, 7*(r.Interval+1)+1)); d = d.AddDate(0, 0, 1) {
			weeks := int(mondayOf(d).Sub(anchorWeek).Hours() / 24 / 7)
			if weeks%r.Interval == 0 && slices.Contains(days, d.Weekday()) {
				return d
			}
		}
		return time.Time{}

	case FreqMonthly:
		mdays := r.ByMonthDay
		if len(mdays) == 0 {
			mdays = []int{anchor.Day()}
		}
		start := monthsBetween(anchor, after)
		for k := start - start%r.Interval; k <= start+r.Interval; k += r.Interval {
			first := civil(anchor.Year(), anchor.Month(), 1).AddDate(0, k, 0)
			for _, md := range mdays {
				d := clampDay(first.Year(), first.Month(), md)
				if d.After(after) {
					return d
				}
			}
		}
		return time.Time{}

	default:
		years := after.Year() - anchor.Year()
		for k := years - years%r.Interval; k <= years+r.Interval; k += r.Interval {
			d := clampDay(anchor.Year()+k, anchor.Month(), anchor.Day())
			if d.After(after) {
				return d
			}
		}
		return time.Time{}
	}
}
