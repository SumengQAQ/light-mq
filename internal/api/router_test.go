package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/app"
	"github.com/SumengQAQ/light-mq/internal/dto"
	"github.com/SumengQAQ/light-mq/internal/infra/primary_key"
	"github.com/SumengQAQ/light-mq/internal/infra/repository"
)

type realTime struct{}

func (realTime) Now() time.Time        { return time.Now() }
func (realTime) Sleep(d time.Duration) { time.Sleep(d) }

func newTestRouter(t *testing.T) Router {
	t.Helper()

	repo := repository.NewMemoryRepo()
	submitService := app.NewSubmitService(
		repo,
		repository.MemoryTransactionManager{},
		realTime{},
		1,
		time.Second,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		time.Second,
		nil,
		&primary_key.Snowflake{},
	)

	return NewRouter(&submitService, nil, nil)
}

func postAddEvent(t *testing.T, router Router, body string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	router.AddEvent(rec, req)
	return rec
}

func TestRouterAddEvent(t *testing.T) {
	router := newTestRouter(t)

	t.Run("正常写入返回 201", func(t *testing.T) {
		body := `{"queue_id":1,"group_name":"group1","seq":1,"end":true,"payload":"aGVsbG8="}`

		rec := postAddEvent(t, router, body)
		if rec.Code != http.StatusCreated {
			t.Fatalf("期望 201，实际 %d：%s", rec.Code, rec.Body.String())
		}

		var out dto.AddEventOut
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("解析响应失败：%v", err)
		}
		if out.EventID == "" {
			t.Fatalf("EventID 为空：%s", rec.Body.String())
		}
	})

	t.Run("seq 为 0 返回 400", func(t *testing.T) {
		body := `{"queue_id":1,"group_name":"group2","seq":0,"end":false,"payload":"aGVsbG8="}`

		rec := postAddEvent(t, router, body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("期望 400，实际 %d：%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("同 seq 同内容重复写入返回 409", func(t *testing.T) {
		body := `{"queue_id":1,"group_name":"group3","seq":1,"end":true,"payload":"aGVsbG8="}`

		if rec := postAddEvent(t, router, body); rec.Code != http.StatusCreated {
			t.Fatalf("第一次期望 201，实际 %d：%s", rec.Code, rec.Body.String())
		}
		rec := postAddEvent(t, router, body)
		if rec.Code != http.StatusConflict {
			t.Fatalf("第二次期望 409，实际 %d：%s", rec.Code, rec.Body.String())
		}
	})
}
