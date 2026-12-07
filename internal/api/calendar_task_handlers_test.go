package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPatchTaskRejectsInvalidPayload(t *testing.T) {
	api := &calendarAPI{}
	for _, body := range []string{`{"titel":"Task"}`, `{"title":"Task","titel":"Other"}`, `{}`, `null`} {
		resp := httptest.NewRecorder()
		api.patchTask(resp, httptest.NewRequest(http.MethodPatch, "/", strings.NewReader(body)))
		if resp.Code != http.StatusBadRequest {
			t.Errorf("запрос %s: статус %d, ожидался 400", body, resp.Code)
		}
	}
}
