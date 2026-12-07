package domain

import (
	"testing"
	"time"
)

func mustRule(t *testing.T, s string) *Recurrence {
	t.Helper()
	r, err := ParseRecurrence(s)
	if err != nil {
		t.Fatalf("ParseRecurrence(%q): %v", s, err)
	}
	return r
}

func TestParseRecurrence(t *testing.T) {
	if r, err := ParseRecurrence(""); r != nil || err != nil {
		t.Fatalf("пустая строка: %v %v", r, err)
	}
	cases := map[string]string{
		"FREQ=DAILY":                         "FREQ=DAILY",
		"RRULE:freq=weekly;byday=th,tu":      "FREQ=WEEKLY;BYDAY=TU,TH",
		"FREQ=WEEKLY;BYDAY=SU,MO;INTERVAL=2": "FREQ=WEEKLY;INTERVAL=2;BYDAY=MO,SU",
		"FREQ=MONTHLY;BYMONTHDAY=31,1":       "FREQ=MONTHLY;BYMONTHDAY=1,31",
		"FREQ=YEARLY;UNTIL=20271231T000000Z": "FREQ=YEARLY;UNTIL=20271231",
		"FREQ=DAILY;INTERVAL=1;COUNT=5":      "FREQ=DAILY;COUNT=5",
	}
	for in, want := range cases {
		if got := mustRule(t, in).String(); got != want {
			t.Errorf("%q → %q, ждали %q", in, got, want)
		}
	}
	for _, bad := range []string{"FREQ=HOURLY", "FREQ=DAILY;BYDAY=MO", "FREQ=WEEKLY;BYMONTHDAY=1", "FREQ=DAILY;INTERVAL=0",
		"FREQ=MONTHLY;BYMONTHDAY=32", "FREQ=DAILY;COUNT=3;UNTIL=20270101", "FREQ=DAILY;BYSETPOS=1", "garbage"} {
		if _, err := ParseRecurrence(bad); err == nil {
			t.Errorf("%q: ждали ошибку", bad)
		}
	}
}

var msk = time.FixedZone("MSK", 3*3600)

func day(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }

func TestNextOccurrence_AllDaySchedule(t *testing.T) {
	now := time.Date(2026, 9, 14, 10, 0, 0, 0, msk)
	cases := []struct {
		name, rule string
		due, want  time.Time
	}{
		{"каждый день, срок сегодня", "FREQ=DAILY", day(2026, 9, 14), day(2026, 9, 15)},
		{"каждые 3 дня: пропущенные не копятся", "FREQ=DAILY;INTERVAL=3", day(2026, 9, 1), day(2026, 9, 16)},
		{"вт/чт из понедельника", "FREQ=WEEKLY;BYDAY=TU,TH", day(2026, 9, 14), day(2026, 9, 15)},
		{"вт/чт, выполнили во вторник заранее", "FREQ=WEEKLY;BYDAY=TU,TH", day(2026, 9, 15), day(2026, 9, 17)},
		{"раз в 2 недели по пн", "FREQ=WEEKLY;INTERVAL=2", day(2026, 9, 14), day(2026, 9, 28)},
		{"раз в 2 недели, просрочено на неделю", "FREQ=WEEKLY;INTERVAL=2", day(2026, 9, 7), day(2026, 9, 21)},
		{"31-го числа — в сентябре 30-е", "FREQ=MONTHLY;BYMONTHDAY=31", day(2026, 8, 31), day(2026, 9, 30)},
		{"ежемесячно по сроку", "FREQ=MONTHLY", day(2026, 9, 14), day(2026, 10, 14)},
		{"1 и 15 числа", "FREQ=MONTHLY;BYMONTHDAY=1,15", day(2026, 9, 1), day(2026, 9, 15)},
		{"ежегодно", "FREQ=YEARLY", day(2026, 9, 14), day(2027, 9, 14)},
		{"29 февраля в невисокосный — 28-е", "FREQ=YEARLY", day(2024, 2, 29), day(2027, 2, 28)},
	}
	for _, c := range cases {
		got, ok := NextOccurrence(NextOccurrenceInput{Rule: mustRule(t, c.rule), From: FromSchedule, Due: c.due, AllDay: true, Now: now, Loc: msk})
		if !ok || !got.Equal(c.want) {
			t.Errorf("%s: %v %v, ждали %v", c.name, got, ok, c.want)
		}
	}
}

func TestNextOccurrence_TimedKeepsClockInZone(t *testing.T) {
	due := time.Date(2026, 9, 14, 18, 30, 0, 0, msk)
	now := time.Date(2026, 9, 14, 12, 0, 0, 0, msk)
	got, ok := NextOccurrence(NextOccurrenceInput{Rule: mustRule(t, "FREQ=WEEKLY;BYDAY=MO,WE"), Due: due, Now: now, Loc: msk})
	want := time.Date(2026, 9, 16, 18, 30, 0, 0, msk)
	if !ok || !got.Equal(want) {
		t.Fatalf("got %v, ждали %v", got, want)
	}
	late := time.Date(2026, 9, 14, 23, 30, 0, 0, msk)
	got, _ = NextOccurrence(NextOccurrenceInput{Rule: mustRule(t, "FREQ=DAILY"), Due: late, Now: late, Loc: msk})
	if want := time.Date(2026, 9, 15, 23, 30, 0, 0, msk); !got.Equal(want) {
		t.Fatalf("got %v, ждали %v", got, want)
	}
}

func TestNextOccurrence_FromCompletion(t *testing.T) {
	now := time.Date(2026, 9, 20, 9, 0, 0, 0, msk)
	got, ok := NextOccurrence(NextOccurrenceInput{Rule: mustRule(t, "FREQ=DAILY;INTERVAL=3"), From: FromCompletion,
		Due: day(2026, 9, 14), AllDay: true, Now: now, Loc: msk})
	if !ok || !got.Equal(day(2026, 9, 23)) {
		t.Fatalf("через 3 дня после выполнения: %v", got)
	}
	got, _ = NextOccurrence(NextOccurrenceInput{Rule: mustRule(t, "FREQ=MONTHLY"), From: FromCompletion,
		Due: day(2026, 1, 10), AllDay: true, Now: time.Date(2026, 1, 31, 12, 0, 0, 0, msk), Loc: msk})
	if !got.Equal(day(2026, 2, 28)) {
		t.Fatalf("месяц после 31 января: %v", got)
	}
}

func TestNextOccurrence_StopsAtCountOrUntil(t *testing.T) {
	now := time.Date(2026, 9, 14, 10, 0, 0, 0, msk)
	in := NextOccurrenceInput{Rule: mustRule(t, "FREQ=DAILY;UNTIL=20260914"), Due: day(2026, 9, 14), AllDay: true, Now: now, Loc: msk}
	if _, ok := NextOccurrence(in); ok {
		t.Fatal("UNTIL в прошлом: правило исчерпано")
	}
	in.Rule = mustRule(t, "FREQ=DAILY;COUNT=3")
	in.DoneCount = 1
	if _, ok := NextOccurrence(in); !ok {
		t.Fatal("COUNT=3, закрыто 2 из 3 — ещё одно вхождение")
	}
	in.DoneCount = 2
	if _, ok := NextOccurrence(in); ok {
		t.Fatal("COUNT=3, закрыто 3 из 3 — конец")
	}
}

func TestNextOccurrence_NoRule(t *testing.T) {
	due := day(2026, 9, 14)
	if _, ok := NextOccurrence(NextOccurrenceInput{Due: due, Now: due}); ok {
		t.Fatal("без правила — не повторяется")
	}
}

func TestMonthlyScheduleKeepsOriginalDay(t *testing.T) {
	anchor := day(2026, 1, 31)
	due := anchor
	rule := mustRule(t, "FREQ=MONTHLY")
	for _, want := range []time.Time{day(2026, 2, 28), day(2026, 3, 31)} {
		next, ok := NextOccurrence(NextOccurrenceInput{
			Rule: rule, From: FromSchedule, Due: due, Anchor: &anchor, AllDay: true, Now: due,
		})
		if !ok || !next.Equal(want) {
			t.Fatalf("after %v: got %v (%v), want %v", due, next, ok, want)
		}
		due = next
	}
}
