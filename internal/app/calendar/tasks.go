package calendar

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"systemOf/internal/domain"
	"systemOf/internal/outbox"
)

const (
	maxDescriptionLen = 20000
	maxTagLen         = 40
	maxTagsPerItem    = 20
	maxChecklistItems = 100
	maxChecklistTitle = 500
	maxReminders      = 10
	minReminderOffset = -60 * 24 * 60
	maxReminderOffset = 24 * 60
)

type DuePatch struct {
	At     *time.Time
	AllDay bool
}

type EndsPatch struct {
	At *time.Time
}

const maxTaskSpan = 24 * time.Hour

func checkTaskRange(dueAt *time.Time, allDay bool, endsAt *time.Time) error {
	if endsAt == nil {
		return nil
	}
	if dueAt == nil || allDay {
		return fmt.Errorf("%w: время окончания — только у задачи со сроком и временем", ErrInvalid)
	}
	if !endsAt.After(*dueAt) {
		return fmt.Errorf("%w: окончание раньше начала", ErrInvalid)
	}
	if endsAt.Sub(*dueAt) > maxTaskSpan {
		return fmt.Errorf("%w: задача не может длиться больше суток", ErrInvalid)
	}
	return nil
}

type TaskPatch struct {
	Title          *string
	Description    *string
	Due            *DuePatch
	Ends           *EndsPatch
	Priority       *int16
	ProjectID      *string
	AssignedTo     *string
	SectionID      *string
	Recurrence     *string
	RecurrenceFrom *string
}

func (s *Service) PatchTask(ctx context.Context, userID, itemID string, patch TaskPatch) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var (
		workspaceID, kind, title, description, assignedTo, recurrence, recurrenceFrom, projectID, sectionID string
		dueAt, endsAt, recurrenceAnchor                                                                     *time.Time
		allDay                                                                                              bool
		priority                                                                                            int16
	)
	err = tx.QueryRow(ctx, `
		SELECT i.workspace_id, i.kind, i.title, COALESCE(i.description, ''), i.due_at, i.ends_at, i.all_day, i.priority,
		       COALESCE(i.assigned_to, ''), COALESCE(i.recurrence, ''), i.recurrence_from, COALESCE(i.section_id, ''), i.recurrence_anchor_at,
		       COALESCE((SELECT l.to_item_id FROM item_links l
		                 WHERE l.from_item_id = i.id AND l.kind = 'belongs_to_project' LIMIT 1), '')
		FROM items i
		WHERE i.id = $1
		  AND i.workspace_id IN (SELECT workspace_id FROM workspace_access WHERE user_id = $2)
		FOR UPDATE`, itemID, userID,
	).Scan(&workspaceID, &kind, &title, &description, &dueAt, &endsAt, &allDay, &priority,
		&assignedTo, &recurrence, &recurrenceFrom, &sectionID, &recurrenceAnchor, &projectID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}

	previous := struct {
		title, assignedTo, recurrence, recurrenceFrom, projectID, sectionID string
		dueAt                                                               *time.Time
		allDay                                                              bool
		priority                                                            int16
	}{title, assignedTo, recurrence, recurrenceFrom, projectID, sectionID, dueAt, allDay, priority}

	if patch.Title != nil {
		title = strings.TrimSpace(*patch.Title)
		if title == "" {
			return fmt.Errorf("%w: название не может быть пустым", ErrInvalid)
		}
	}
	if patch.Description != nil {
		description = strings.TrimSpace(*patch.Description)
		if utf8.RuneCountInString(description) > maxDescriptionLen {
			return fmt.Errorf("%w: описание — до %d символов", ErrInvalid, maxDescriptionLen)
		}
	}
	if patch.Due != nil {
		if endsAt != nil && dueAt != nil && patch.Due.At != nil && !patch.Due.AllDay {
			shifted := endsAt.Add(patch.Due.At.Sub(*dueAt))
			endsAt = &shifted
		}
		dueAt, allDay = patch.Due.At, patch.Due.AllDay && patch.Due.At != nil
	}
	if patch.Ends != nil {
		endsAt = patch.Ends.At
	}
	if dueAt == nil || allDay {
		endsAt = nil
	}
	if err := checkTaskRange(dueAt, allDay, endsAt); err != nil {
		return err
	}
	if patch.Priority != nil {
		priority = *patch.Priority
	}
	newProject, newAssignee := "", ""
	if patch.ProjectID != nil && *patch.ProjectID != projectID {
		projectID, newProject = *patch.ProjectID, *patch.ProjectID
	}
	if patch.AssignedTo != nil && *patch.AssignedTo != assignedTo {
		assignedTo, newAssignee = *patch.AssignedTo, *patch.AssignedTo
	}
	if patch.Recurrence != nil {
		rule, err := domain.ParseRecurrence(*patch.Recurrence)
		if err != nil {
			return fmt.Errorf("%w: %s", ErrInvalid, strings.TrimPrefix(err.Error(), domain.ErrRecurrence.Error()+": "))
		}
		recurrence = rule.String()
	}
	if patch.RecurrenceFrom != nil {
		if *patch.RecurrenceFrom != string(domain.FromSchedule) && *patch.RecurrenceFrom != string(domain.FromCompletion) {
			return fmt.Errorf("%w: отсчёт повтора — schedule или completion", ErrInvalid)
		}
		recurrenceFrom = *patch.RecurrenceFrom
	}
	if recurrence != "" && dueAt == nil {
		return fmt.Errorf("%w: для повтора нужен срок", ErrInvalid)
	}
	if recurrence == "" {
		recurrenceAnchor = nil
	} else if recurrenceAnchor == nil || !sameDue(previous.dueAt, previous.allDay, dueAt, allDay) ||
		recurrence != previous.recurrence || recurrenceFrom != previous.recurrenceFrom {
		recurrenceAnchor = dueAt
	}
	if err := validateTaskRefs(ctx, tx, userID, workspaceID, priority, newProject, newAssignee); err != nil {
		return err
	}
	if projectID != previous.projectID {
		sectionID = ""
	}
	if patch.SectionID != nil {
		sectionID = *patch.SectionID
	}
	if sectionID != previous.sectionID {
		if err := checkSection(ctx, tx, sectionID, projectID); err != nil {
			return err
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE items SET title = $2, description = NULLIF($3, ''), due_at = $4, all_day = $5, priority = $6,
		                 assigned_to = NULLIF($7, ''), recurrence = NULLIF($8, ''), recurrence_from = $9,
		                 section_id = NULLIF($10, ''), ends_at = $11, recurrence_anchor_at = $12,
		                 reminder_offsets = CASE WHEN all_day <> $5 THEN NULL ELSE reminder_offsets END,
		                 updated_at = now()
		WHERE id = $1`,
		itemID, title, description, dueAt, allDay, priority, assignedTo, recurrence, recurrenceFrom, sectionID, endsAt, recurrenceAnchor,
	); err != nil {
		return err
	}
	if patch.ProjectID != nil {
		if _, err := tx.Exec(ctx,
			`DELETE FROM item_links WHERE from_item_id = $1 AND kind = 'belongs_to_project'`, itemID); err != nil {
			return err
		}
		if projectID != "" {
			if _, err := tx.Exec(ctx, `
				INSERT INTO item_links (from_item_id, to_item_id, kind)
				VALUES ($1, $2, 'belongs_to_project') ON CONFLICT DO NOTHING`, itemID, projectID); err != nil {
				return err
			}
		}
	}
	if err := recordTaskPatchHistory(ctx, tx, userID, itemID, previous.title, title, previous.priority, priority); err != nil {
		return err
	}
	if !sameDue(previous.dueAt, previous.allDay, dueAt, allDay) {
		if err := recordHistory(ctx, tx, itemID, userID, HistoryDue, dueHistory(previous.dueAt, previous.allDay), dueHistory(dueAt, allDay)); err != nil {
			return err
		}
	}
	if assignedTo != previous.assignedTo {
		if err := recordHistory(ctx, tx, itemID, userID, HistoryAssignee, optionalString(previous.assignedTo), optionalString(assignedTo)); err != nil {
			return err
		}
	}
	if projectID != previous.projectID {
		oldRef, err := projectRef(ctx, tx, previous.projectID)
		if err != nil {
			return err
		}
		newRef, err := projectRef(ctx, tx, projectID)
		if err != nil {
			return err
		}
		if err := recordHistory(ctx, tx, itemID, userID, HistoryProject, oldRef, newRef); err != nil {
			return err
		}
	}
	if sectionID != previous.sectionID && projectID == previous.projectID {
		oldRef, err := sectionRef(ctx, tx, previous.sectionID)
		if err != nil {
			return err
		}
		newRef, err := sectionRef(ctx, tx, sectionID)
		if err != nil {
			return err
		}
		if err := recordHistory(ctx, tx, itemID, userID, HistorySection, oldRef, newRef); err != nil {
			return err
		}
	}
	if recurrence != previous.recurrence || (recurrence != "" && recurrenceFrom != previous.recurrenceFrom) {
		rec := func(rule, from string) any {
			if rule == "" {
				return nil
			}
			return recurrenceValue{Rule: rule, From: from}
		}
		if err := recordHistory(ctx, tx, itemID, userID, HistoryRecurrence,
			rec(previous.recurrence, previous.recurrenceFrom), rec(recurrence, recurrenceFrom)); err != nil {
			return err
		}
	}
	if err := appendItemChanged(ctx, tx, itemID, workspaceID, kind, "user_action"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func recordTaskPatchHistory(ctx context.Context, tx pgx.Tx, userID, itemID, oldTitle, newTitle string, oldPriority, newPriority int16) error {
	if newTitle != oldTitle {
		if err := recordHistory(ctx, tx, itemID, userID, HistoryTitle, oldTitle, newTitle); err != nil {
			return err
		}
	}
	if newPriority != oldPriority {
		return recordHistory(ctx, tx, itemID, userID, HistoryPriority, oldPriority, newPriority)
	}
	return nil
}

func projectRef(ctx context.Context, tx pgx.Tx, projectID string) (any, error) {
	if projectID == "" {
		return nil, nil
	}
	ref := refValue{ID: projectID}
	err := tx.QueryRow(ctx, `SELECT title FROM items WHERE id = $1`, projectID).Scan(&ref.Title)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	return ref, nil
}

type ChecklistItem struct {
	ID       string `json:"id"`
	Title    string `json:"title"`
	Done     bool   `json:"done"`
	Position int    `json:"position"`
}

type Completion struct {
	OccurrenceDue *time.Time `json:"occurrence_due,omitempty"`
	CompletedAt   time.Time  `json:"completed_at"`
	CompletedBy   *string    `json:"completed_by,omitempty"`
}

type TaskDetail struct {
	ItemSummary
	Description     string          `json:"description"`
	Checklist       []ChecklistItem `json:"checklist"`
	ReminderOffsets *[]int32        `json:"reminder_offsets"`
	Completions     []Completion    `json:"completions"`
	CompletionCount int             `json:"completion_count"`
	Attachments     []Attachment    `json:"attachments"`
	History         []HistoryEntry  `json:"history"`
	HistoryCount    int             `json:"history_count"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
}

const recentCompletions = 20

func (s *Service) GetTask(ctx context.Context, userID, itemID string) (TaskDetail, error) {
	var (
		d           TaskDetail
		hasOffsets  bool
		offsets     []int32
		description string
	)
	row := s.pool.QueryRow(ctx, `
		SELECT `+itemSummaryColumns+`,
		       COALESCE(i.description, ''), i.reminder_offsets IS NOT NULL, COALESCE(i.reminder_offsets, '{}'),
		       i.created_at, i.updated_at
		FROM items i
		LEFT JOIN item_links l ON l.from_item_id = i.id AND l.kind = 'belongs_to_project'
		LEFT JOIN items p ON p.id = l.to_item_id
		LEFT JOIN users u ON u.id = i.assigned_to
		WHERE i.id = $1
		  AND i.workspace_id IN (SELECT workspace_id FROM workspace_access WHERE user_id = $2)`, itemID, userID)
	summary, err := scanItemSummary(row, &description, &hasOffsets, &offsets, &d.CreatedAt, &d.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return TaskDetail{}, ErrNotFound
	}
	if err != nil {
		return TaskDetail{}, err
	}
	d.ItemSummary, d.Description = summary, description
	if hasOffsets {
		d.ReminderOffsets = &offsets
	}

	d.Checklist, err = s.checklist(ctx, itemID)
	if err != nil {
		return TaskDetail{}, err
	}
	if d.Attachments, err = s.attachments(ctx, itemID); err != nil {
		return TaskDetail{}, err
	}
	if d.History, d.HistoryCount, err = s.history(ctx, itemID); err != nil {
		return TaskDetail{}, err
	}

	rows, err := s.pool.Query(ctx, `
		SELECT occurrence_due, completed_at, completed_by, count(*) OVER ()
		FROM item_completions WHERE item_id = $1
		ORDER BY completed_at DESC LIMIT $2`, itemID, recentCompletions)
	if err != nil {
		return TaskDetail{}, err
	}
	defer rows.Close()
	d.Completions = []Completion{}
	for rows.Next() {
		var c Completion
		if err := rows.Scan(&c.OccurrenceDue, &c.CompletedAt, &c.CompletedBy, &d.CompletionCount); err != nil {
			return TaskDetail{}, err
		}
		d.Completions = append(d.Completions, c)
	}
	return d, rows.Err()
}

func (s *Service) checklist(ctx context.Context, itemID string) ([]ChecklistItem, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, title, done, position FROM checklist_items
		WHERE item_id = $1 ORDER BY position, created_at`, itemID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ChecklistItem{}
	for rows.Next() {
		var c ChecklistItem
		if err := rows.Scan(&c.ID, &c.Title, &c.Done, &c.Position); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func lockItem(ctx context.Context, tx pgx.Tx, userID, itemID string) (workspaceID, kind string, err error) {
	err = tx.QueryRow(ctx, `
		SELECT workspace_id, kind FROM items
		WHERE id = $1 AND workspace_id IN (SELECT workspace_id FROM workspace_access WHERE user_id = $2)
		FOR UPDATE`, itemID, userID).Scan(&workspaceID, &kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", ErrNotFound
	}
	return workspaceID, kind, err
}

func appendItemChanged(ctx context.Context, tx pgx.Tx, itemID, workspaceID, kind, reason string) error {
	return outbox.Append(ctx, tx, domain.TopicItemChanged, itemID, domain.ItemChanged{
		ItemID: itemID, WorkspaceID: workspaceID, Kind: kind, ChangedAt: time.Now(), Reason: reason,
	})
}

func NormalizeTags(in []string) ([]string, error) {
	out := make([]string, 0, len(in))
	for _, raw := range in {
		t := strings.ToLower(strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(raw), "#")))
		t = strings.Join(strings.FieldsFunc(t, unicode.IsSpace), "-")
		if t == "" {
			continue
		}
		if utf8.RuneCountInString(t) > maxTagLen {
			return nil, fmt.Errorf("%w: тег — до %d символов", ErrInvalid, maxTagLen)
		}
		if !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	if len(out) > maxTagsPerItem {
		return nil, fmt.Errorf("%w: не больше %d тегов", ErrInvalid, maxTagsPerItem)
	}
	slices.Sort(out)
	return out, nil
}

func (s *Service) SetTags(ctx context.Context, userID, itemID string, tags []string) ([]string, error) {
	tags, err := NormalizeTags(tags)
	if err != nil {
		return nil, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	workspaceID, kind, err := lockItem(ctx, tx, userID, itemID)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM item_tags WHERE item_id = $1`, itemID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO item_tags (item_id, tag) SELECT $1, unnest($2::text[])`, itemID, tags); err != nil {
		return nil, err
	}
	if err := appendItemChanged(ctx, tx, itemID, workspaceID, kind, "tags"); err != nil {
		return nil, err
	}
	return tags, tx.Commit(ctx)
}

type TagCount struct {
	Tag   string `json:"tag"`
	Count int    `json:"count"`
}

func (s *Service) ListTags(ctx context.Context, userID string) ([]TagCount, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT t.tag, count(*) FROM item_tags t
		JOIN items i ON i.id = t.item_id
		WHERE i.workspace_id IN (SELECT workspace_id FROM workspace_access WHERE user_id = $1)
		GROUP BY t.tag ORDER BY count(*) DESC, t.tag LIMIT 200`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []TagCount{}
	for rows.Next() {
		var t TagCount
		if err := rows.Scan(&t.Tag, &t.Count); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func checklistTitle(raw string) (string, error) {
	t := strings.TrimSpace(raw)
	if t == "" {
		return "", fmt.Errorf("%w: пункт не может быть пустым", ErrInvalid)
	}
	if utf8.RuneCountInString(t) > maxChecklistTitle {
		return "", fmt.Errorf("%w: пункт — до %d символов", ErrInvalid, maxChecklistTitle)
	}
	return t, nil
}

func (s *Service) AddChecklistItem(ctx context.Context, userID, itemID, title string) (ChecklistItem, error) {
	title, err := checklistTitle(title)
	if err != nil {
		return ChecklistItem{}, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ChecklistItem{}, err
	}
	defer tx.Rollback(ctx)
	workspaceID, kind, err := lockItem(ctx, tx, userID, itemID)
	if err != nil {
		return ChecklistItem{}, err
	}
	c := ChecklistItem{ID: domain.NewID(), Title: title}
	var count int
	if err := tx.QueryRow(ctx,
		`SELECT count(*), COALESCE(max(position) + 1, 0) FROM checklist_items WHERE item_id = $1`, itemID,
	).Scan(&count, &c.Position); err != nil {
		return ChecklistItem{}, err
	}
	if count >= maxChecklistItems {
		return ChecklistItem{}, fmt.Errorf("%w: в чеклисте не больше %d пунктов", ErrInvalid, maxChecklistItems)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO checklist_items (id, item_id, title, position) VALUES ($1, $2, $3, $4)`,
		c.ID, itemID, c.Title, c.Position); err != nil {
		return ChecklistItem{}, err
	}
	if err := appendItemChanged(ctx, tx, itemID, workspaceID, kind, "checklist"); err != nil {
		return ChecklistItem{}, err
	}
	return c, tx.Commit(ctx)
}

func (s *Service) UpdateChecklistItem(ctx context.Context, userID, itemID, checklistID string, title *string, done *bool) (ChecklistItem, error) {
	if title != nil {
		t, err := checklistTitle(*title)
		if err != nil {
			return ChecklistItem{}, err
		}
		title = &t
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ChecklistItem{}, err
	}
	defer tx.Rollback(ctx)
	workspaceID, kind, err := lockItem(ctx, tx, userID, itemID)
	if err != nil {
		return ChecklistItem{}, err
	}
	var c ChecklistItem
	err = tx.QueryRow(ctx, `
		UPDATE checklist_items SET title = COALESCE($3, title), done = COALESCE($4, done)
		WHERE id = $1 AND item_id = $2
		RETURNING id, title, done, position`, checklistID, itemID, title, done,
	).Scan(&c.ID, &c.Title, &c.Done, &c.Position)
	if errors.Is(err, pgx.ErrNoRows) {
		return ChecklistItem{}, ErrNotFound
	}
	if err != nil {
		return ChecklistItem{}, err
	}
	if err := appendItemChanged(ctx, tx, itemID, workspaceID, kind, "checklist"); err != nil {
		return ChecklistItem{}, err
	}
	return c, tx.Commit(ctx)
}

func (s *Service) DeleteChecklistItem(ctx context.Context, userID, itemID, checklistID string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	workspaceID, kind, err := lockItem(ctx, tx, userID, itemID)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `DELETE FROM checklist_items WHERE id = $1 AND item_id = $2`, checklistID, itemID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	if err := appendItemChanged(ctx, tx, itemID, workspaceID, kind, "checklist"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) ReorderChecklist(ctx context.Context, userID, itemID string, ids []string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	workspaceID, kind, err := lockItem(ctx, tx, userID, itemID)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE checklist_items c SET position = o.ord
		FROM unnest($2::text[]) WITH ORDINALITY AS o(id, ord)
		WHERE c.id = o.id AND c.item_id = $1`, itemID, ids); err != nil {
		return err
	}
	if err := appendItemChanged(ctx, tx, itemID, workspaceID, kind, "checklist"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) SetDependency(ctx context.Context, userID, itemID, dependsOnID string) error {
	if itemID == dependsOnID && itemID != "" {
		return fmt.Errorf("%w: запись не может ждать саму себя", ErrInvalid)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	workspaceID, kind, err := lockItem(ctx, tx, userID, itemID)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM item_links WHERE from_item_id = $1 AND kind = 'depends_on'`, itemID); err != nil {
		return err
	}
	if dependsOnID != "" {
		var ok bool
		err := tx.QueryRow(ctx, `
			SELECT true FROM items
			WHERE id = $1 AND workspace_id IN (SELECT workspace_id FROM workspace_access WHERE user_id = $2)`,
			dependsOnID, userID).Scan(&ok)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		cycle, err := waitsFor(ctx, tx, dependsOnID, itemID)
		if err != nil {
			return err
		}
		if cycle {
			return fmt.Errorf("%w: вышел бы круг — эта запись уже ждёт выбранную", ErrInvalid)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO item_links (from_item_id, to_item_id, kind) VALUES ($1, $2, 'depends_on')`,
			itemID, dependsOnID); err != nil {
			return err
		}
	}
	if err := appendItemChanged(ctx, tx, itemID, workspaceID, kind, "depends_on"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func waitsFor(ctx context.Context, tx pgx.Tx, id, target string) (bool, error) {
	seen := map[string]bool{}
	for id != "" && !seen[id] {
		if id == target {
			return true, nil
		}
		seen[id] = true
		var next *string
		err := tx.QueryRow(ctx,
			`SELECT to_item_id FROM item_links WHERE from_item_id = $1 AND kind = 'depends_on' LIMIT 1`, id).Scan(&next)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if next == nil {
			return false, nil
		}
		id = *next
	}
	return false, nil
}

func (s *Service) TaskOrder(ctx context.Context, userID string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT item_id FROM task_user_order WHERE user_id = $1 ORDER BY position`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Service) SetTaskOrder(ctx context.Context, userID string, ids []string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `DELETE FROM task_user_order WHERE user_id = $1`, userID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO task_user_order (user_id, item_id, position)
		SELECT $1, o.id, o.ord
		FROM unnest($2::text[]) WITH ORDINALITY AS o(id, ord)
		JOIN items i ON i.id = o.id
		WHERE i.workspace_id IN (SELECT workspace_id FROM workspace_access WHERE user_id = $1)
		ON CONFLICT (user_id, item_id) DO NOTHING`, userID, ids); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) SetReminders(ctx context.Context, userID, itemID string, offsets []int) error {
	var stored []int32
	if offsets != nil {
		if len(offsets) > maxReminders {
			return fmt.Errorf("%w: не больше %d напоминаний", ErrInvalid, maxReminders)
		}
		stored = make([]int32, 0, len(offsets))
		for _, o := range offsets {
			if o < minReminderOffset || o > maxReminderOffset {
				return fmt.Errorf("%w: напоминание — от 60 дней до срока до суток после", ErrInvalid)
			}
			if !slices.Contains(stored, int32(o)) {
				stored = append(stored, int32(o))
			}
		}
		slices.Sort(stored)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	workspaceID, kind, err := lockItem(ctx, tx, userID, itemID)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE items SET reminder_offsets = $2, updated_at = now() WHERE id = $1`, itemID, stored); err != nil {
		return err
	}
	if err := appendItemChanged(ctx, tx, itemID, workspaceID, kind, "reminders"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) completeOccurrence(ctx context.Context, tx pgx.Tx, userID, itemID string) (bool, error) {
	var (
		rule, from, status, workspaceID, kind string
		dueAt, anchor                         *time.Time
		allDay                                bool
	)
	err := tx.QueryRow(ctx, `
		SELECT COALESCE(recurrence, ''), recurrence_from, status, workspace_id, kind, due_at, recurrence_anchor_at, all_day
		FROM items
		WHERE id = $1 AND workspace_id IN (SELECT workspace_id FROM workspace_access WHERE user_id = $2)
		FOR UPDATE`, itemID, userID,
	).Scan(&rule, &from, &status, &workspaceID, &kind, &dueAt, &anchor, &allDay)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if rule == "" || dueAt == nil || !domain.ItemStatus(status).Open() {
		return false, nil
	}
	parsed, err := domain.ParseRecurrence(rule)
	if err != nil {
		slog.Warn("calendar: битое правило повтора, задача закрывается как обычная", "item_id", itemID, "rule", rule, "err", err)
		return false, nil
	}

	var done int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM item_completions WHERE item_id = $1`, itemID).Scan(&done); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO item_completions (id, item_id, occurrence_due, completed_by) VALUES ($1, $2, $3, $4)`,
		domain.NewID(), itemID, dueAt, userID); err != nil {
		return false, err
	}

	next, ok := domain.NextOccurrence(domain.NextOccurrenceInput{
		Rule: parsed, From: domain.RecurrenceFrom(from), Due: *dueAt, Anchor: anchor, AllDay: allDay,
		Now: time.Now(), Loc: s.loc, DoneCount: done,
	})
	if !ok {
		return false, nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE items SET due_at = $2, ends_at = ends_at + ($2::timestamptz - due_at),
		                 recurrence_anchor_at = COALESCE(recurrence_anchor_at, due_at), updated_at = now()
		WHERE id = $1`, itemID, next); err != nil {
		return false, err
	}
	if err := recordHistory(ctx, tx, itemID, userID, HistoryOccurrence, dueHistory(dueAt, allDay), dueHistory(&next, allDay)); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE checklist_items SET done = false WHERE item_id = $1`, itemID); err != nil {
		return false, err
	}
	if err := appendItemChanged(ctx, tx, itemID, workspaceID, kind, "occurrence_completed"); err != nil {
		return false, err
	}
	return true, nil
}
