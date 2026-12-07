package api

import (
	"encoding/json"
	"errors"
	"net/http"

	"systemOf/internal/app/calendar"
)

func (c *calendarAPI) getTask(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	task, err := c.svc.GetTask(r.Context(), userID, r.PathValue("id"))
	if err != nil {
		writeCalendarError(w, err, "не удалось загрузить задачу")
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (c *calendarAPI) patchTask(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	var raw map[string]json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		writeError(w, http.StatusBadRequest, "некорректный запрос")
		return
	}
	patch, err := decodeTaskPatch(raw)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := c.svc.PatchTask(r.Context(), userID, r.PathValue("id"), patch); err != nil {
		writeCalendarError(w, err, "не удалось сохранить изменения")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

var errBadField = errors.New("некорректное значение поля")

func decodeTaskPatch(raw map[string]json.RawMessage) (calendar.TaskPatch, error) {
	var patch calendar.TaskPatch
	if len(raw) == 0 {
		return patch, errBadField
	}
	for field := range raw {
		switch field {
		case "title", "description", "project_id", "assigned_to", "section_id", "recurrence", "recurrence_from",
			"priority", "due_at", "ends_at":
		default:
			return patch, errBadField
		}
	}
	optString := func(key string) (*string, error) {
		v, ok := raw[key]
		if !ok {
			return nil, nil
		}
		var value *string
		if err := json.Unmarshal(v, &value); err != nil {
			return nil, errBadField
		}
		out := ""
		if value != nil {
			out = *value
		}
		return &out, nil
	}
	var err error
	if patch.Title, err = optString("title"); err != nil {
		return patch, err
	}
	if patch.Description, err = optString("description"); err != nil {
		return patch, err
	}
	if patch.ProjectID, err = optString("project_id"); err != nil {
		return patch, err
	}
	if patch.AssignedTo, err = optString("assigned_to"); err != nil {
		return patch, err
	}
	if patch.SectionID, err = optString("section_id"); err != nil {
		return patch, err
	}
	if patch.Recurrence, err = optString("recurrence"); err != nil {
		return patch, err
	}
	if patch.RecurrenceFrom, err = optString("recurrence_from"); err != nil {
		return patch, err
	}
	if v, ok := raw["priority"]; ok {
		var n int16
		if err := json.Unmarshal(v, &n); err != nil {
			return patch, errBadField
		}
		patch.Priority = &n
	}
	if v, ok := raw["due_at"]; ok {
		var dueText *string
		if err := json.Unmarshal(v, &dueText); err != nil {
			return patch, errBadField
		}
		at, allDay, err := parseDueAt(dueText)
		if err != nil {
			return patch, err
		}
		patch.Due = &calendar.DuePatch{At: at, AllDay: allDay}
	}
	if v, ok := raw["ends_at"]; ok {
		var endText *string
		if err := json.Unmarshal(v, &endText); err != nil {
			return patch, errBadField
		}
		at, err := parseEndsAt(endText)
		if err != nil {
			return patch, err
		}
		patch.Ends = &calendar.EndsPatch{At: at}
	}
	return patch, nil
}

func (c *calendarAPI) setTags(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	var body struct {
		Tags []string `json:"tags"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "некорректный запрос")
		return
	}
	tags, err := c.svc.SetTags(r.Context(), userID, r.PathValue("id"), body.Tags)
	if err != nil {
		writeCalendarError(w, err, "не удалось сохранить теги")
		return
	}
	writeJSON(w, http.StatusOK, map[string][]string{"tags": tags})
}

func (c *calendarAPI) listTags(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	tags, err := c.svc.ListTags(r.Context(), userID)
	if err != nil {
		writeCalendarError(w, err, "не удалось загрузить теги")
		return
	}
	writeJSON(w, http.StatusOK, tags)
}

func (c *calendarAPI) addChecklistItem(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	var body struct {
		Title string `json:"title"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "некорректный запрос")
		return
	}
	item, err := c.svc.AddChecklistItem(r.Context(), userID, r.PathValue("id"), body.Title)
	if err != nil {
		writeCalendarError(w, err, "не удалось добавить пункт")
		return
	}
	writeJSON(w, http.StatusCreated, item)
}

func (c *calendarAPI) updateChecklistItem(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	var body struct {
		Title *string `json:"title"`
		Done  *bool   `json:"done"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "некорректный запрос")
		return
	}
	item, err := c.svc.UpdateChecklistItem(r.Context(), userID, r.PathValue("id"), r.PathValue("cid"), body.Title, body.Done)
	if err != nil {
		writeCalendarError(w, err, "не удалось изменить пункт")
		return
	}
	writeJSON(w, http.StatusOK, item)
}

func (c *calendarAPI) deleteChecklistItem(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	if err := c.svc.DeleteChecklistItem(r.Context(), userID, r.PathValue("id"), r.PathValue("cid")); err != nil {
		writeCalendarError(w, err, "не удалось удалить пункт")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *calendarAPI) reorderChecklist(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	var body struct {
		IDs []string `json:"ids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "некорректный запрос")
		return
	}
	if err := c.svc.ReorderChecklist(r.Context(), userID, r.PathValue("id"), body.IDs); err != nil {
		writeCalendarError(w, err, "не удалось изменить порядок")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *calendarAPI) setDependency(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	var body struct {
		ItemID string `json:"item_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "некорректный запрос")
		return
	}
	if err := c.svc.SetDependency(r.Context(), userID, r.PathValue("id"), body.ItemID); err != nil {
		writeCalendarError(w, err, "не удалось изменить зависимость")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *calendarAPI) taskOrder(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	ids, err := c.svc.TaskOrder(r.Context(), userID)
	if err != nil {
		writeCalendarError(w, err, "не удалось загрузить порядок задач")
		return
	}
	writeJSON(w, http.StatusOK, map[string][]string{"ids": ids})
}

func (c *calendarAPI) setTaskOrder(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	var body struct {
		IDs []string `json:"ids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "некорректный запрос")
		return
	}
	if err := c.svc.SetTaskOrder(r.Context(), userID, body.IDs); err != nil {
		writeCalendarError(w, err, "не удалось изменить порядок задач")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *calendarAPI) setReminders(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	var body struct {
		Offsets []int `json:"offsets"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "некорректный запрос")
		return
	}
	if err := c.svc.SetReminders(r.Context(), userID, r.PathValue("id"), body.Offsets); err != nil {
		writeCalendarError(w, err, "не удалось сохранить напоминания")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *calendarAPI) createAttachment(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	var in calendar.AttachmentInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "некорректный запрос")
		return
	}
	out, err := c.svc.CreateAttachmentUpload(r.Context(), userID, r.PathValue("id"), in)
	if err != nil {
		writeCalendarError(w, err, "не удалось начать загрузку")
		return
	}
	writeJSON(w, http.StatusCreated, out)
}

func (c *calendarAPI) completeAttachment(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	out, err := c.svc.CompleteAttachment(r.Context(), userID, r.PathValue("id"), r.PathValue("aid"))
	if err != nil {
		writeCalendarError(w, err, "не удалось завершить загрузку")
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (c *calendarAPI) deleteAttachment(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	if err := c.svc.DeleteAttachment(r.Context(), userID, r.PathValue("id"), r.PathValue("aid")); err != nil {
		writeCalendarError(w, err, "не удалось удалить файл")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *calendarAPI) attachment(w http.ResponseWriter, r *http.Request) {
	userID, _ := userIDFromContext(r.Context())
	url, err := c.svc.AttachmentURL(r.Context(), userID, r.PathValue("aid"), r.URL.Query().Get("download") == "1")
	if err != nil {
		writeCalendarError(w, err, "не удалось получить файл")
		return
	}
	w.Header().Set("Cache-Control", "private, max-age=3000")
	http.Redirect(w, r, url, http.StatusFound)
}
