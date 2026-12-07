package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"systemOf/internal/bus"
	"systemOf/internal/domain"
	"systemOf/internal/outbox"
)

type Scheduler struct {
	pool *pgxpool.Pool
	loc  *time.Location
}

func New(pool *pgxpool.Pool) *Scheduler {
	return &Scheduler{pool: pool, loc: time.UTC}
}

func (s *Scheduler) SetLocation(loc *time.Location) {
	if loc != nil {
		s.loc = loc
	}
}

func (s *Scheduler) Start(ctx context.Context, consumer bus.Consumer) error {
	return consumer.Subscribe(ctx, domain.TopicItemChanged, s.handleItemChanged)
}

func (s *Scheduler) handleItemChanged(ctx context.Context, e bus.Event) error {
	var evt domain.ItemChanged
	if err := json.Unmarshal(e.Payload, &evt); err != nil {
		return fmt.Errorf("scheduler: разбор ItemChanged: %w", err)
	}
	if evt.Reason == "deleted" {
		return nil
	}

	item, err := s.loadItem(ctx, evt.ItemID)
	if errors.Is(err, pgx.ErrNoRows) {
		slog.Warn("scheduler: item не найден, пропускаю", "item_id", evt.ItemID)
		return nil
	}
	if err != nil {
		return fmt.Errorf("scheduler: загрузка item %s: %w", evt.ItemID, err)
	}

	if !item.Status.Open() || item.Kind == domain.ItemKindProject {
		return s.cancelPendingDeliveries(ctx, item.ID)
	}

	anchor := s.anchorFor(item)

	if item.CustomReminders {
		if err := s.syncCustomReminders(ctx, item); err != nil {
			return err
		}
	} else if err := s.ensureDefaultReminder(ctx, item, anchor); err != nil {
		return err
	}
	return s.syncDeliveries(ctx, item, anchor)
}

type itemSnapshot struct {
	ID              string
	Kind            domain.ItemKind
	Status          domain.ItemStatus
	DueAt           *time.Time
	StartsAt        *time.Time
	AllDay          bool
	CustomReminders bool
	ReminderOffsets []int32
}

func (s *Scheduler) loadItem(ctx context.Context, itemID string) (itemSnapshot, error) {
	var (
		snap         itemSnapshot
		kind, status string
	)
	snap.ID = itemID
	err := s.pool.QueryRow(ctx,
		`SELECT kind, status, due_at, starts_at, all_day,
		        reminder_offsets IS NOT NULL, COALESCE(reminder_offsets, '{}')
		 FROM items WHERE id = $1`, itemID,
	).Scan(&kind, &status, &snap.DueAt, &snap.StartsAt, &snap.AllDay, &snap.CustomReminders, &snap.ReminderOffsets)
	snap.Kind = domain.ItemKind(kind)
	snap.Status = domain.ItemStatus(status)
	return snap, err
}

func (s *Scheduler) anchorFor(item itemSnapshot) *time.Time {
	if item.Kind == domain.ItemKindEvent {
		return item.StartsAt
	}
	return item.DueAt
}

func (s *Scheduler) reminderBaseTime(item itemSnapshot, anchor time.Time) time.Time {
	if item.Kind == domain.ItemKindEvent || !item.AllDay {
		return anchor
	}
	d := anchor.UTC()
	return time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, s.loc)
}

func defaultOffsetFor(kind domain.ItemKind) int {
	if kind == domain.ItemKindEvent {
		return -15
	}
	return -24 * 60
}

func (s *Scheduler) loadUserOffsetForItem(ctx context.Context, item itemSnapshot) (int, error) {
	var eventOffset, taskOffset int
	err := s.pool.QueryRow(ctx, `
		SELECT
			COALESCE(us.reminder_offset_event_min, $1),
			COALESCE(us.reminder_offset_task_min,  $2)
		FROM workspaces w
		LEFT JOIN core.user_settings us ON us.user_id = w.owner_user_id
		WHERE w.id = (SELECT workspace_id FROM items WHERE id = $3)
		LIMIT 1`,
		defaultOffsetFor(domain.ItemKindEvent),
		defaultOffsetFor(domain.ItemKindTask),
		item.ID,
	).Scan(&eventOffset, &taskOffset)
	if errors.Is(err, pgx.ErrNoRows) {
		return defaultOffsetFor(item.Kind), nil
	}
	if err != nil {
		return 0, err
	}
	if item.Kind == domain.ItemKindEvent {
		return eventOffset, nil
	}
	return taskOffset, nil
}

func (s *Scheduler) ensureDefaultReminder(ctx context.Context, item itemSnapshot, anchor *time.Time) error {
	if anchor == nil {
		return nil
	}

	offsetMin, err := s.loadUserOffsetForItem(ctx, item)
	if err != nil {
		return fmt.Errorf("scheduler: загрузка настроек напоминаний для %s: %w", item.ID, err)
	}

	if err := s.removeRemindersWithOtherOffsets(ctx, item.ID, offsetMin); err != nil {
		return err
	}

	exists, err := s.reminderExists(ctx, item.ID, offsetMin)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}

	if _, err := s.pool.Exec(ctx,
		`INSERT INTO reminders (item_id, offset_min, channel) VALUES ($1, $2, 'telegram')`,
		item.ID, offsetMin,
	); err != nil {
		return fmt.Errorf("scheduler: создание напоминания для %s: %w", item.ID, err)
	}

	slog.Info("scheduler создал напоминание по умолчанию",
		"item_id", item.ID, "kind", item.Kind, "offset_min", offsetMin)
	return nil
}

func (s *Scheduler) reminderExists(ctx context.Context, itemID string, offsetMin int) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM reminders WHERE item_id = $1 AND offset_min = $2)`,
		itemID, offsetMin,
	).Scan(&exists)
	return exists, err
}

func (s *Scheduler) syncDeliveries(ctx context.Context, item itemSnapshot, anchor *time.Time) error {
	if anchor == nil {
		return s.cancelPendingDeliveries(ctx, item.ID)
	}

	if _, err := s.pool.Exec(ctx,
		`UPDATE deliveries SET state = 'skipped'
		 WHERE item_id = $1 AND state = 'pending' AND occurrence_at <> $2`,
		item.ID, *anchor,
	); err != nil {
		return fmt.Errorf("scheduler: отмена устаревших доставок %s: %w", item.ID, err)
	}

	rows, err := s.pool.Query(ctx,
		`SELECT offset_min, channel FROM reminders WHERE item_id = $1`, item.ID)
	if err != nil {
		return err
	}
	defer rows.Close()

	type reminderRow struct {
		offsetMin int
		channel   string
	}
	var reminders []reminderRow
	for rows.Next() {
		var r reminderRow
		if err := rows.Scan(&r.offsetMin, &r.channel); err != nil {
			return err
		}
		reminders = append(reminders, r)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	base := s.reminderBaseTime(item, *anchor)
	for _, r := range reminders {
		fireAt := base.Add(time.Duration(r.offsetMin) * time.Minute)

		if err := s.upsertDelivery(ctx, item.ID, *anchor, r.offsetMin, r.channel, fireAt); err != nil {
			return fmt.Errorf("scheduler: upsert доставки %s: %w", item.ID, err)
		}
	}
	return nil
}

func (s *Scheduler) upsertDelivery(ctx context.Context, itemID string, occurrenceAt time.Time, offsetMin int, channel string, fireAt time.Time) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var deliveryID int64
	err = tx.QueryRow(ctx, `
		INSERT INTO deliveries (item_id, occurrence_at, offset_min, channel, fire_at)
		SELECT $1::text, $2::timestamptz, $3::int, $4::text, $5::timestamptz
		WHERE $5::timestamptz > now() - interval '1 minute'
		   OR EXISTS (SELECT 1 FROM deliveries d
		              WHERE d.item_id = $1 AND d.occurrence_at = $2 AND d.offset_min = $3 AND d.channel = $4)
		ON CONFLICT (item_id, occurrence_at, offset_min, channel) DO UPDATE
		SET fire_at = EXCLUDED.fire_at, state = 'pending'
		WHERE deliveries.state = 'pending'
		   OR (deliveries.state = 'skipped' AND deliveries.attempts = 0
		       AND deliveries.fire_at > now() AND EXCLUDED.fire_at > now())
		RETURNING id`,
		itemID, occurrenceAt, offsetMin, channel, fireAt,
	).Scan(&deliveryID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}

	if err := outbox.Append(ctx, tx, domain.TopicDeliveryScheduled, fmt.Sprint(deliveryID),
		domain.DeliveryScheduled{DeliveryID: deliveryID, FireAt: fireAt}); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *Scheduler) cancelPendingDeliveries(ctx context.Context, itemID string) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE deliveries SET state = 'skipped' WHERE item_id = $1 AND state = 'pending'`,
		itemID)
	return err
}

func (s *Scheduler) syncCustomReminders(ctx context.Context, item itemSnapshot) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	offsets := item.ReminderOffsets
	if offsets == nil {
		offsets = []int32{}
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM reminders WHERE item_id = $1 AND NOT (offset_min = ANY($2::int[]))`, item.ID, offsets); err != nil {
		return fmt.Errorf("scheduler: удаление лишних напоминаний %s: %w", item.ID, err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE deliveries SET state = 'skipped'
		 WHERE item_id = $1 AND state = 'pending' AND NOT (offset_min = ANY($2::int[]))`, item.ID, offsets); err != nil {
		return fmt.Errorf("scheduler: отмена доставок лишних напоминаний %s: %w", item.ID, err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO reminders (item_id, offset_min, channel)
		SELECT $1, o, 'telegram' FROM unnest($2::int[]) AS o
		WHERE NOT EXISTS (SELECT 1 FROM reminders r WHERE r.item_id = $1 AND r.offset_min = o)`,
		item.ID, offsets); err != nil {
		return fmt.Errorf("scheduler: добавление напоминаний %s: %w", item.ID, err)
	}
	return tx.Commit(ctx)
}

func (s *Scheduler) removeRemindersWithOtherOffsets(ctx context.Context, itemID string, offsetMin int) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx,
		`DELETE FROM reminders WHERE item_id = $1 AND offset_min <> $2`, itemID, offsetMin)
	if err != nil {
		return fmt.Errorf("scheduler: удаление устаревших напоминаний %s: %w", itemID, err)
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx,
		`UPDATE deliveries SET state = 'skipped'
		 WHERE item_id = $1 AND state = 'pending' AND offset_min <> $2`, itemID, offsetMin); err != nil {
		return fmt.Errorf("scheduler: отмена доставок устаревших напоминаний %s: %w", itemID, err)
	}
	slog.Info("scheduler: упреждение напоминания изменилось, старое удалено", "item_id", itemID, "offset_min", offsetMin)
	return tx.Commit(ctx)
}
