package app

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/infra/repository"
)

type mockTime struct {
	now time.Time
}

func (m *mockTime) Now() time.Time {
	return m.now
}

func (m *mockTime) Sleep(d time.Duration) {
	m.now = m.now.Add(d)
}

func newTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func waitForGroupState(
	t *testing.T,
	repo *repository.MemoryRepo,
	id event_group_id.EventGroupID,
	want state.State,
) {
	t.Helper()

	deadline := time.Now().Add(time.Second)
	for {
		got, err := repo.GetEventGroup(context.Background(), id)
		if err == nil && got.State == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待事件组进入 %v 超时，当前 %+v", want, got)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// fakePrimaryKey 按顺序返回预设的 EventID，用完了就一直返回最后一个。
type fakePrimaryKey struct {
	ids []types.EventID
	i   int
}

func (f *fakePrimaryKey) Get() types.EventID {
	if len(f.ids) == 0 {
		return ""
	}
	if f.i >= len(f.ids) {
		return f.ids[len(f.ids)-1]
	}
	id := f.ids[f.i]
	f.i++
	return id
}
