package calendar

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"systemOf/internal/domain"
)

func TestNormalizeTags(t *testing.T) {
	got, err := NormalizeTags([]string{" #Счета ", "счета", "купить  продукты", "", "#"})
	if err != nil || !slices.Equal(got, []string{"купить-продукты", "счета"}) {
		t.Fatalf("got %v, %v", got, err)
	}
	many := make([]string, maxTagsPerItem+1)
	for i := range many {
		many[i] = string(rune('a' + i))
	}
	if _, err := NormalizeTags(many); !errors.Is(err, ErrInvalid) {
		t.Fatalf("больше %d тегов: %v", maxTagsPerItem, err)
	}
}

func TestCheckTaskRange(t *testing.T) {
	at := func(h, m int) *time.Time {
		v := time.Date(2026, 10, 20, h, m, 0, 0, time.UTC)
		return &v
	}
	cases := []struct {
		name   string
		due    *time.Time
		allDay bool
		ends   *time.Time
		ok     bool
	}{
		{"без конца — всегда можно", at(14, 0), false, nil, true},
		{"интервал в пределах суток", at(14, 0), false, at(15, 30), true},
		{"конец без срока", nil, false, at(15, 30), false},
		{"конец у задачи на весь день", at(0, 0), true, at(15, 30), false},
		{"конец раньше начала", at(14, 0), false, at(13, 0), false},
		{"конец равен началу", at(14, 0), false, at(14, 0), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := checkTaskRange(c.due, c.allDay, c.ends)
			if c.ok != (err == nil) {
				t.Fatalf("ok=%v, err=%v", c.ok, err)
			}
			if err != nil && !errors.Is(err, ErrInvalid) {
				t.Fatalf("ошибка не ErrInvalid: %v", err)
			}
		})
	}
	long := time.Date(2026, 10, 21, 14, 1, 0, 0, time.UTC)
	if err := checkTaskRange(at(14, 0), false, &long); !errors.Is(err, ErrInvalid) {
		t.Fatalf("дольше суток: %v", err)
	}
}

func TestIntegration_TaskCard(t *testing.T) {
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
	svc := New(pool)
	svc.SetLocation(msk)

	suffix := domain.NewID()
	alice, bob, householdID := "alice_"+suffix, "bob_"+suffix, "hh_"+suffix
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, u := range []string{alice, bob} {
		exec(`INSERT INTO core.users (id, email, login, password_hash, name) VALUES ($1, $2, left(replace($1, '-', ''), 24), 'x', $1)`, u, u+"@test.local")
	}
	exec(`INSERT INTO core.households (id, name) VALUES ($1, 'Дом')`, householdID)
	exec(`INSERT INTO core.household_members (household_id, user_id, role) VALUES ($1, $2, 'admin'), ($1, $3, 'member')`, householdID, alice, bob)
	sharedWorkspaceID := domain.NewID()
	exec(`INSERT INTO calendar.workspaces (id, name, kind, household_id) VALUES ($1, 'Общее', 'household', $2)`, sharedWorkspaceID, householdID)
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DELETE FROM calendar.workspaces WHERE id = $1`, sharedWorkspaceID)
		_, _ = pool.Exec(ctx, `DELETE FROM core.households WHERE id = $1`, householdID)
		if _, err := pool.Exec(ctx, `DELETE FROM core.users WHERE id = ANY($1)`, []string{alice, bob}); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		pool.Close()
	})

	due := time.Date(2026, 9, 14, 0, 0, 0, 0, time.UTC)
	taskID, err := svc.CreateTask(ctx, alice, CreateTaskInput{WorkspaceID: sharedWorkspaceID, Title: "Полить цветы", DueAt: &due, AllDay: true, AssignedTo: bob})
	if err != nil {
		t.Fatal(err)
	}
	str := func(s string) *string { return &s }

	moved := time.Date(2026, 9, 15, 0, 0, 0, 0, time.UTC)
	if err := svc.PatchTask(ctx, alice, taskID, TaskPatch{Due: &DuePatch{At: &moved, AllDay: true}, Description: str("  раз в три дня  ")}); err != nil {
		t.Fatal(err)
	}
	task, err := svc.GetTask(ctx, bob, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if task.AssignedTo == nil || *task.AssignedTo != bob || task.Description != "раз в три дня" || !task.DueAt.Equal(moved) || !task.AllDay {
		t.Fatalf("после PATCH: %+v", task)
	}
	if task.ReminderOffsets != nil {
		t.Fatalf("напоминания по умолчанию — nil: %v", *task.ReminderOffsets)
	}

	if err := svc.PatchTask(ctx, alice, taskID, TaskPatch{Title: str(" ")}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("пустое название: %v", err)
	}
	if err := svc.PatchTask(ctx, alice, taskID, TaskPatch{Recurrence: str("FREQ=HOURLY")}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("неподдерживаемый повтор: %v", err)
	}
	if err := svc.PatchTask(ctx, alice, taskID, TaskPatch{AssignedTo: str(alice + "x")}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("исполнитель не из воркспейса: %v", err)
	}

	tags, err := svc.SetTags(ctx, bob, taskID, []string{"#Дом", "цветы", "дом"})
	if err != nil || !slices.Equal(tags, []string{"дом", "цветы"}) {
		t.Fatalf("теги: %v, %v", tags, err)
	}
	counts, err := svc.ListTags(ctx, alice)
	if err != nil || len(counts) != 2 {
		t.Fatalf("подсказки тегов: %+v, %v", counts, err)
	}
	first, err := svc.AddChecklistItem(ctx, alice, taskID, "Кухня")
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.AddChecklistItem(ctx, alice, taskID, "Балкон")
	if err != nil {
		t.Fatal(err)
	}
	done := true
	if _, err := svc.UpdateChecklistItem(ctx, bob, taskID, first.ID, nil, &done); err != nil {
		t.Fatal(err)
	}
	if err := svc.ReorderChecklist(ctx, alice, taskID, []string{second.ID, first.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UpdateChecklistItem(ctx, alice, taskID, "нет-такого", nil, &done); !errors.Is(err, ErrNotFound) {
		t.Fatalf("чужой пункт: %v", err)
	}
	items, err := svc.ListItems(ctx, alice, "task", "pending", sharedWorkspaceID)
	if err != nil || len(items) != 1 || items[0].ChecklistDone != 1 || items[0].ChecklistTotal != 2 || !slices.Equal(items[0].Tags, tags) {
		t.Fatalf("строка списка: %+v, %v", items, err)
	}

	if err := svc.SetReminders(ctx, alice, taskID, []int{}); err != nil {
		t.Fatal(err)
	}
	if task, _ = svc.GetTask(ctx, alice, taskID); task.ReminderOffsets == nil || len(*task.ReminderOffsets) != 0 {
		t.Fatalf("без напоминаний: %v", task.ReminderOffsets)
	}
	if err := svc.SetReminders(ctx, alice, taskID, []int{540, -1440, 540}); err != nil {
		t.Fatal(err)
	}
	if task, _ = svc.GetTask(ctx, alice, taskID); task.ReminderOffsets == nil || !slices.Equal(*task.ReminderOffsets, []int32{-1440, 540}) {
		t.Fatalf("свои напоминания: %v", task.ReminderOffsets)
	}
	if err := svc.SetReminders(ctx, alice, taskID, []int{-100 * 24 * 60}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("за 100 дней: %v", err)
	}
	timed := time.Date(2026, 9, 15, 7, 0, 0, 0, time.UTC)
	if err := svc.PatchTask(ctx, alice, taskID, TaskPatch{Due: &DuePatch{At: &timed}}); err != nil {
		t.Fatal(err)
	}
	if task, _ = svc.GetTask(ctx, alice, taskID); task.ReminderOffsets != nil {
		t.Fatalf("после смены на время напоминания не сброшены: %v", *task.ReminderOffsets)
	}
	if err := svc.PatchTask(ctx, alice, taskID, TaskPatch{Due: &DuePatch{At: &moved, AllDay: true}}); err != nil {
		t.Fatal(err)
	}

	if err := svc.PatchTask(ctx, alice, taskID, TaskPatch{Recurrence: str("FREQ=DAILY;INTERVAL=3")}); err != nil {
		t.Fatal(err)
	}
	if err := svc.MarkDone(ctx, bob, taskID); err != nil {
		t.Fatal(err)
	}
	task, err = svc.GetTask(ctx, alice, taskID)
	if err != nil {
		t.Fatal(err)
	}
	today := time.Now().In(msk)
	todayUTC := time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, time.UTC)
	if task.Status != "pending" || task.DueAt == nil || !task.DueAt.After(todayUTC) || !task.DueAt.After(moved) {
		t.Fatalf("повтор не переехал: %s %v", task.Status, task.DueAt)
	}
	if task.CompletionCount != 1 || task.Completions[0].CompletedBy == nil || *task.Completions[0].CompletedBy != bob {
		t.Fatalf("история выполнений: %+v", task.Completions)
	}
	for _, c := range task.Checklist {
		if c.Done {
			t.Fatalf("пункты чеклиста не сняты: %+v", task.Checklist)
		}
	}

	if err := svc.PatchTask(ctx, alice, taskID, TaskPatch{Recurrence: str("FREQ=DAILY;COUNT=2")}); err != nil {
		t.Fatal(err)
	}
	if err := svc.MarkDone(ctx, alice, taskID); err != nil {
		t.Fatal(err)
	}
	if task, _ = svc.GetTask(ctx, alice, taskID); task.Status != "done" || task.CompletionCount != 2 {
		t.Fatalf("COUNT=2 после второго выполнения: %s, %d", task.Status, task.CompletionCount)
	}

	if err := svc.PatchTask(ctx, alice, taskID, TaskPatch{Due: &DuePatch{}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("срок снят при повторе: %v", err)
	}
	if err := svc.PatchTask(ctx, alice, taskID, TaskPatch{Due: &DuePatch{}, Recurrence: str("")}); err != nil {
		t.Fatal(err)
	}

	c, err := svc.AddComment(ctx, bob, taskID, CommentInput{Body: "полил"})
	if err != nil || c.AuthorID == nil || *c.AuthorID != bob {
		t.Fatalf("автор комментария: %+v, %v", c, err)
	}
	if _, err := svc.GetTask(ctx, "nobody_"+suffix, taskID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("чужая карточка: %v", err)
	}

	task, err = svc.GetTask(ctx, alice, taskID)
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]int{}
	for _, h := range task.History {
		fields[h.Field]++
	}
	if task.History[len(task.History)-1].Field != HistoryCreated || fields[HistoryOccurrence] != 1 || fields[HistoryStatus] != 1 ||
		fields[HistoryRecurrence] != 3 || fields[HistoryDue] < 3 {
		t.Fatalf("история: %v", fields)
	}
	for _, f := range []string{"tags", "checklist", "description", "reminders", HistoryTitle, HistoryAssignee} {
		if fields[f] != 0 {
			t.Fatalf("лишнее в истории %q: %v", f, fields)
		}
	}
	if task.HistoryCount != len(task.History) {
		t.Fatalf("history_count %d, записей %d", task.HistoryCount, len(task.History))
	}
	if err := svc.SetStatus(ctx, alice, taskID, "done"); err != nil {
		t.Fatal(err)
	}
	if d2, _ := svc.GetTask(ctx, alice, taskID); d2.HistoryCount != task.HistoryCount {
		t.Fatalf("повторное «выполнено» записано в историю")
	}

	if _, err := svc.AddComment(ctx, alice, taskID, CommentInput{Body: "@чужой", Mentions: []string{"nobody_" + suffix}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("упоминание не участника: %v", err)
	}
	if _, err := svc.AddComment(ctx, alice, taskID, CommentInput{Body: "  "}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("пустой комментарий: %v", err)
	}
	mentionComment, err := svc.AddComment(ctx, alice, taskID, CommentInput{Body: "@bob глянь", Mentions: []string{bob, alice, bob}})
	if err != nil || !slices.Equal(mentionComment.Mentions, []string{bob, alice}) {
		t.Fatalf("комментарий с упоминанием: %+v, %v", mentionComment, err)
	}
	notice, err := svc.CommentNotice(ctx, mentionComment.ID)
	if err != nil || notice.AuthorName != alice || len(notice.Recipients) != 1 || notice.Recipients[0].UserID != bob || !notice.Recipients[0].Mentioned {
		t.Fatalf("получатели упоминания: %+v, %v", notice, err)
	}
	if n, _ := svc.CommentNotice(ctx, c.ID); len(n.Recipients) != 0 {
		t.Fatalf("исполнитель сам себе: %+v", n.Recipients)
	}
	plain, err := svc.AddComment(ctx, alice, taskID, CommentInput{Body: "без упоминания"})
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := svc.CommentNotice(ctx, plain.ID); len(n.Recipients) != 1 || n.Recipients[0].UserID != bob || n.Recipients[0].Mentioned {
		t.Fatalf("исполнитель без упоминания: %+v", n.Recipients)
	}

	pdf := AttachmentInput{Filename: "a.pdf", Mime: "application/pdf", SizeBytes: 10}
	if _, err := svc.CreateAttachmentUpload(ctx, alice, taskID, pdf); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("без хранилища: %v", err)
	}
	fs := &fakeFiles{objects: map[string]int64{}}
	svc.SetFileStorage(fs)
	if _, err := svc.CreateAttachmentUpload(ctx, alice, taskID, AttachmentInput{Filename: "x.svg", Mime: "image/svg+xml", SizeBytes: 10}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("svg: %v", err)
	}
	if _, err := svc.CreateAttachmentUpload(ctx, "nobody_"+suffix, taskID, pdf); !errors.Is(err, ErrNotFound) {
		t.Fatalf("чужая задача: %v", err)
	}
	upload, err := svc.CreateAttachmentUpload(ctx, alice, taskID, AttachmentInput{Filename: "docs/замер.pdf", Mime: "application/pdf; charset=binary", SizeBytes: 10})
	if err != nil || upload.Attachment.Filename != "замер.pdf" || upload.UploadURL == "" {
		t.Fatalf("загрузка: %+v, %v", upload, err)
	}
	if _, err := svc.CompleteAttachment(ctx, alice, taskID, upload.Attachment.ID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("подтверждение без объекта: %v", err)
	}
	fs.objects["calendar/"+upload.Attachment.ID] = 1234
	a, err := svc.CompleteAttachment(ctx, bob, taskID, upload.Attachment.ID)
	if err != nil || a.SizeBytes != 1234 {
		t.Fatalf("подтверждение: %+v, %v", a, err)
	}
	withFile, err := svc.AddComment(ctx, bob, taskID, CommentInput{AttachmentIDs: []string{a.ID}})
	if err != nil {
		t.Fatalf("комментарий только с файлом: %v", err)
	}
	if _, err := svc.AddComment(ctx, bob, taskID, CommentInput{Body: "x", AttachmentIDs: []string{"нет"}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("чужой файл в комментарии: %v", err)
	}
	if url, err := svc.AttachmentURL(ctx, bob, a.ID, false); err != nil || url != "get:calendar/"+a.ID+":inline" {
		t.Fatalf("ссылка: %q, %v", url, err)
	}
	if _, err := svc.AttachmentURL(ctx, "nobody_"+suffix, a.ID, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ссылка чужому: %v", err)
	}
	if items, _ := svc.ListItems(ctx, alice, "task", "", sharedWorkspaceID); len(items) != 1 || items[0].AttachmentCount != 1 {
		t.Fatalf("счётчик файлов: %+v", items)
	}
	if err := svc.DeleteAttachment(ctx, bob, taskID, a.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok := fs.objects["calendar/"+a.ID]; ok {
		t.Fatalf("объект не удалён")
	}
	comments, _ := svc.ListComments(ctx, alice, taskID)
	for _, comment := range comments {
		if comment.ID == withFile.ID && len(comment.AttachmentIDs) != 0 {
			t.Fatalf("удалённый файл остался в комментарии: %+v", comment)
		}
	}
	task, _ = svc.GetTask(ctx, alice, taskID)
	if len(task.Attachments) != 0 || task.History[0].Field != HistoryAttachmentRemoved || task.History[1].Field != HistoryAttachmentAdded {
		t.Fatalf("файлы и история после удаления: %+v %+v", task.Attachments, task.History[:2])
	}

	up2, err := svc.CreateAttachmentUpload(ctx, alice, taskID, AttachmentInput{Filename: "фото.jpg", Mime: "image/jpeg", SizeBytes: 5})
	if err != nil {
		t.Fatal(err)
	}
	fs.objects["calendar/"+up2.Attachment.ID] = 5
	if _, err := svc.CompleteAttachment(ctx, alice, taskID, up2.Attachment.ID); err != nil {
		t.Fatal(err)
	}
	if err := svc.DeleteItem(ctx, alice, taskID); err != nil {
		t.Fatal(err)
	}
	if err := svc.CollectGarbageAttachments(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := fs.objects["calendar/"+up2.Attachment.ID]; ok {
		t.Fatalf("уборка не удалила объект удалённой задачи")
	}
}

func TestIntegration_TaskTimeRange(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL не задан")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	svc := New(pool)

	user := "u_" + domain.NewID()
	ws := domain.NewID()
	if _, err := pool.Exec(ctx,
		`INSERT INTO core.users (id, email, login, password_hash, name) VALUES ($1, $2, left(replace($1, '-', ''), 24), 'x', $1)`,
		user, user+"@test.local"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx,
		`INSERT INTO calendar.workspaces (id, name, kind, owner_user_id) VALUES ($1, 'Личное', 'personal', $2)`, ws, user); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DELETE FROM calendar.workspaces WHERE id = $1`, ws)
		_, _ = pool.Exec(ctx, `DELETE FROM core.users WHERE id = $1`, user)
		pool.Close()
	})

	due := time.Date(2026, 10, 20, 14, 0, 0, 0, time.UTC)
	ends := due.Add(90 * time.Minute)
	id, err := svc.CreateTask(ctx, user, CreateTaskInput{WorkspaceID: ws, Title: "Созвон", DueAt: &due, EndsAt: &ends})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateTask(ctx, user, CreateTaskInput{WorkspaceID: ws, Title: "Плохая", DueAt: &due, EndsAt: &due}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("конец равен началу: %v", err)
	}

	moved := due.Add(2 * time.Hour)
	if err := svc.PatchTask(ctx, user, id, TaskPatch{Due: &DuePatch{At: &moved}}); err != nil {
		t.Fatal(err)
	}
	d, err := svc.GetTask(ctx, user, id)
	if err != nil {
		t.Fatal(err)
	}
	if d.EndsAt == nil || !d.EndsAt.Equal(moved.Add(90*time.Minute)) {
		t.Fatalf("конец не переехал со сроком: %v", d.EndsAt)
	}

	day := time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC)
	if err := svc.PatchTask(ctx, user, id, TaskPatch{Due: &DuePatch{At: &day, AllDay: true}}); err != nil {
		t.Fatal(err)
	}
	if d, err = svc.GetTask(ctx, user, id); err != nil {
		t.Fatal(err)
	}
	if d.EndsAt != nil {
		t.Fatalf("конец остался у задачи на весь день: %v", d.EndsAt)
	}
}

type fakeFiles struct{ objects map[string]int64 }

func (f *fakeFiles) PresignPut(_ context.Context, key, _ string, _ int64, _ time.Duration) (string, error) {
	return "put:" + key, nil
}

func (f *fakeFiles) PresignGet(_ context.Context, key, _ string, inline bool, _ time.Duration) (string, error) {
	if inline {
		return "get:" + key + ":inline", nil
	}
	return "get:" + key, nil
}

func (f *fakeFiles) Stat(_ context.Context, key string) (int64, error) {
	size, ok := f.objects[key]
	if !ok {
		return 0, errors.New("нет объекта")
	}
	return size, nil
}

func (f *fakeFiles) Remove(_ context.Context, key string) error {
	delete(f.objects, key)
	return nil
}
