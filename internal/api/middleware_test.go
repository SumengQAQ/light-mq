package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProtectAuthAndBodyLimit(t *testing.T) {
	router, _ := newTestRouter(t)
	handler := Protect(http.HandlerFunc(router.AddEvent), "secret-token", 1024)

	body := `{"queue_id":1,"group_name":"protect-test","seq":1,"end":true,"payload":"aGVsbG8="}`

	t.Run("未带 token 返回 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("期望 401，实际 %d：%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("错误 token 返回 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer wrong-token")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("期望 401，实际 %d：%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("正确 token 正常写入", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer secret-token")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("期望 201，实际 %d：%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("请求体超过上限返回 413", func(t *testing.T) {
		bigBody := `{"queue_id":1,"group_name":"protect-big","seq":1,"end":true,"payload":"` +
			strings.Repeat("a", 2048) + `"}`
		req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewBufferString(bigBody))
		req.Header.Set("Authorization", "Bearer secret-token")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("期望 413，实际 %d：%s", rec.Code, rec.Body.String())
		}
	})
}
