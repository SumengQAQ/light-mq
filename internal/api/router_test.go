package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/app"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/dto"
	"github.com/SumengQAQ/light-mq/internal/infra/primary_key"
	"github.com/SumengQAQ/light-mq/internal/infra/repository"
)

type realTime struct{}

func (realTime) Now() time.Time        { return time.Now() }
func (realTime) Sleep(d time.Duration) { time.Sleep(d) }

func newTestRouter(t *testing.T) (Router, *repository.MemoryRepo) {
	t.Helper()

	repo := repository.NewMemoryRepo()
	tx := &repository.MemoryTransactionManager{}
	submitService := app.NewSubmitService(
		repo,
		tx,
		realTime{},
		1,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		time.Second,
		&primary_key.Snowflake{},
	)
	applyResultService := app.NewApplyResultService(
		repo,
		tx,
		realTime{},
		2,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)

	return NewRouter(&submitService, &applyResultService), repo
}

func postAddEvent(t *testing.T, router Router, body string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	router.AddEvent(rec, req)
	return rec
}

func TestRouterAddEvent(t *testing.T) {
	router, _ := newTestRouter(t)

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

	t.Run("队列超出范围返回 400", func(t *testing.T) {
		body := `{"queue_id":2,"group_name":"group-bad","seq":1,"end":true,"payload":"aGVsbG8="}`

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

func postHandleResult(t *testing.T, router Router, body string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(http.MethodPost, "/results", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	router.HandleResult(rec, req)
	return rec
}

func prepareGroup(
	t *testing.T,
	repo *repository.MemoryRepo,
	id event_group_id.EventGroupID,
	st state.State,
) {
	t.Helper()

	ctx := context.Background()
	ev, err := event.NewEvent("e1", id, 1, true, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.AddNewEvent(ctx, ev, realTime{}); err != nil {
		t.Fatal(err)
	}

	group, err := repo.GetEventGroup(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	group.State = st
	if err := repo.UpdateEventGroupState(ctx, group, realTime{}); err != nil {
		t.Fatal(err)
	}
}

func TestRouterHandleResult(t *testing.T) {
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group1"}

	t.Run("Processing 返回成功写入 Success", func(t *testing.T) {
		router, repo := newTestRouter(t)
		prepareGroup(t, repo, id, state.Processing)

		rec := postHandleResult(t, router, `{"queue_id":1,"group_name":"group1","success":true}`)
		if rec.Code != http.StatusCreated {
			t.Fatalf("期望 201，实际 %d：%s", rec.Code, rec.Body.String())
		}

		got, err := repo.GetEventGroup(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != state.Success {
			t.Fatalf("期望 Success，实际 %v", got.State)
		}
	})

	t.Run("Processing 返回失败写入 Failed", func(t *testing.T) {
		router, repo := newTestRouter(t)
		prepareGroup(t, repo, id, state.Processing)

		rec := postHandleResult(t, router, `{"queue_id":1,"group_name":"group1","success":false}`)
		if rec.Code != http.StatusCreated {
			t.Fatalf("期望 201，实际 %d：%s", rec.Code, rec.Body.String())
		}

		got, err := repo.GetEventGroup(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != state.Failed || got.Retry != 1 {
			t.Fatalf("期望 Failed retry 1，实际 %v retry %d", got.State, got.Retry)
		}
	})

	t.Run("Pending 组返回 409", func(t *testing.T) {
		router, repo := newTestRouter(t)
		prepareGroup(t, repo, id, state.Pending)

		rec := postHandleResult(t, router, `{"queue_id":1,"group_name":"group1","success":true}`)
		if rec.Code != http.StatusConflict {
			t.Fatalf("期望 409，实际 %d：%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("找不到事件组返回 404", func(t *testing.T) {
		router, _ := newTestRouter(t)

		rec := postHandleResult(t, router, `{"queue_id":1,"group_name":"missing","success":true}`)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("期望 404，实际 %d：%s", rec.Code, rec.Body.String())
		}
	})
}
