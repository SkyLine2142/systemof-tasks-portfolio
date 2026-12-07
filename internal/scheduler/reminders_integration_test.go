package scheduler

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"systemOf/internal/bus"
	"systemOf/internal/domain"
)

func TestReminderBaseTime(t *testing.T) {
	msk := time.FixedZone("MSK", 3*3600)
	s := New(nil)
	s.SetLocation(msk)
	due := time.Date(2026, 9, 20, 0, 0, 0, 0, time.UTC)
	allDay := itemSnapshot{Kind: domain.ItemKindTask, AllDay: true}
	if got, want := s.reminderBaseTime(allDay, due).Add(9*time.Hour), time.Date(2026, 9, 20, 9, 0, 0, 0, msk); !got.Equal(want) {
		t.Fatalf("в день задачи в 9:00: %v, ждали %v", got, want)
	}
	timed := itemSnapshot{Kind: domain.ItemKindTask}
	at := time.Date(2026, 9, 20, 15, 30, 0, 0, msk)
	if got := s.reminderBaseTime(timed, at); !got.Equal(at) {
		t.Fatalf("задача со временем: %v", got)
	}
}

func TestIntegration_ReminderScheduling(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL не задан")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	msk := time.FixedZone("MSK", 3*3600)
	scheduler := New(pool)
	scheduler.SetLocation(msk)

	suffix := domain.NewID()
	userID, workspaceID, itemID := "u_"+suffix, domain.NewID(), domain.NewID()
	execSQL := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	execSQL(`INSERT INTO core.users (id, email, login, password_hash, name) VALUES ($1, $2, left(replace($1, '-', ''), 24), 'x', 'u')`, userID, userID+"@test.local")
	execSQL(`INSERT INTO calendar.workspaces (id, name, kind, owner_user_id) VALUES ($1, 'Личное', 'personal', $2)`, workspaceID, userID)
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DELETE FROM calendar.workspaces WHERE id = $1`, workspaceID)
		_, _ = pool.Exec(ctx, `DELETE FROM core.users WHERE id = $1`, userID)
		pool.Close()
	})

	futureDate := time.Now().In(msk).AddDate(0, 0, 10)
	due := time.Date(futureDate.Year(), futureDate.Month(), futureDate.Day(), 0, 0, 0, 0, time.UTC)
	execSQL(`INSERT INTO calendar.items (id, workspace_id, kind, title, status, due_at, all_day, reminder_offsets)
	      VALUES ($1, $2, 'task', 't', 'pending', $3, true, '{540,-43200}')`, itemID, workspaceID, due)

	handleItemChanged := func() {
		t.Helper()
		payload, _ := json.Marshal(domain.ItemChanged{ItemID: itemID, WorkspaceID: workspaceID, Kind: "task", Reason: "reminders"})
		if err := scheduler.handleItemChanged(ctx, bus.Event{Topic: domain.TopicItemChanged, Key: itemID, Payload: payload}); err != nil {
			t.Fatal(err)
		}
	}
	pendingFireTimesByOffset := func() map[int]time.Time {
		t.Helper()
		rows, err := pool.Query(ctx, `SELECT offset_min, fire_at FROM calendar.deliveries WHERE item_id = $1 AND state = 'pending'`, itemID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		fireTimes := map[int]time.Time{}
		for rows.Next() {
			var offsetMin int
			var fireAt time.Time
			if err := rows.Scan(&offsetMin, &fireAt); err != nil {
				t.Fatal(err)
			}
			fireTimes[offsetMin] = fireAt
		}
		return fireTimes
	}

	handleItemChanged()
	got := pendingFireTimesByOffset()
	want := time.Date(due.Year(), due.Month(), due.Day(), 9, 0, 0, 0, msk)
	if len(got) != 1 || !got[540].Equal(want) {
		t.Fatalf("доставки: %v, ждали только 540 → %v (за 30 дней — в прошлом, не создаётся)", got, want)
	}

	rescheduledDue := due.AddDate(0, 0, 1)
	execSQL(`UPDATE calendar.items SET due_at = $2 WHERE id = $1`, itemID, rescheduledDue)
	handleItemChanged()
	if got = pendingFireTimesByOffset(); len(got) != 1 || !got[540].Equal(want.AddDate(0, 0, 1)) {
		t.Fatalf("после переноса: %v", got)
	}
	execSQL(`UPDATE calendar.items SET due_at = $2 WHERE id = $1`, itemID, due)
	handleItemChanged()
	if got = pendingFireTimesByOffset(); len(got) != 1 || !got[540].Equal(want) {
		t.Fatalf("после возврата срока: %v", got)
	}

	var reminderCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM calendar.reminders WHERE item_id = $1`, itemID).Scan(&reminderCount); err != nil || reminderCount != 2 {
		t.Fatalf("reminders: %d, %v", reminderCount, err)
	}

	execSQL(`UPDATE calendar.items SET reminder_offsets = '{-240}' WHERE id = $1`, itemID)
	handleItemChanged()
	got = pendingFireTimesByOffset()
	if len(got) != 1 || !got[-240].Equal(want.Add(-13*time.Hour)) {
		t.Fatalf("после смены: %v", got)
	}

	execSQL(`UPDATE calendar.items SET reminder_offsets = '{}' WHERE id = $1`, itemID)
	handleItemChanged()
	if got = pendingFireTimesByOffset(); len(got) != 0 {
		t.Fatalf("без напоминаний: %v", got)
	}
	execSQL(`UPDATE calendar.items SET reminder_offsets = NULL WHERE id = $1`, itemID)
	handleItemChanged()
	if got = pendingFireTimesByOffset(); len(got) != 1 {
		t.Fatalf("по умолчанию: %v", got)
	}

	tag, err := pool.Exec(ctx, `UPDATE calendar.deliveries SET state = 'sent' WHERE item_id = $1 AND state = 'pending'`, itemID)
	if err != nil {
		t.Fatal(err)
	}
	if tag.RowsAffected() != 1 {
		t.Fatalf("помечено отправленными %d доставок, ожидалась одна", tag.RowsAffected())
	}
	handleItemChanged()
	if got = pendingFireTimesByOffset(); len(got) != 0 {
		t.Fatalf("уже отправленная доставка снова запланирована: %v", got)
	}

	execSQL(`UPDATE calendar.items SET due_at = $2 WHERE id = $1`, itemID, due.AddDate(0, 0, 2))
	handleItemChanged()
	if got = pendingFireTimesByOffset(); len(got) != 1 {
		t.Fatalf("перед сменой типа ожидалась одна доставка: %v", got)
	}

	execSQL(`UPDATE calendar.items SET kind = 'project', project_status = 'planned' WHERE id = $1`, itemID)
	handleItemChanged()
	if got = pendingFireTimesByOffset(); len(got) != 0 {
		t.Fatalf("напоминание о дедлайне проекта: %v", got)
	}
}

func TestEnsureDefaultReminderReturnsSettingsError(t *testing.T) {
	ctx := context.Background()
	config, err := pgxpool.ParseConfig("postgres://localhost/calendar_test?sslmode=disable&pool_min_conns=0&pool_min_idle_conns=0")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	pool.Close()

	scheduler := New(pool)
	due := time.Now().Add(48 * time.Hour)
	err = scheduler.ensureDefaultReminder(ctx, itemSnapshot{ID: "task", Kind: domain.ItemKindTask}, &due)
	if err == nil || !strings.Contains(err.Error(), "загрузка настроек напоминаний") {
		t.Fatalf("ожидалась ошибка чтения настроек, получено: %v", err)
	}
}
