package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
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

func TestLocalEventSubmitter(t *testing.T) {
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group1"}
	ctx := context.Background()

	newAddEvent := func(pkIDs ...types.EventID) (*repository.MemoryRepo, *mockTime, port.EventSubmitter) {
		repo := repository.NewMemoryRepo()
		mt := &mockTime{now: time.Now()}
		tx := &repository.MemoryTransactionManager{}
		addEvent := NewLocalEventSubmitter(repo, tx, mt, time.Second, &fakePrimaryKey{ids: pkIDs})
		return repo, mt, addEvent
	}

	t.Run("正常写入", func(t *testing.T) {
		repo, _, addEvent := newAddEvent("e1")

		if _, err := addEvent(ctx, id, 1, true, []byte("x")); err != nil {
			t.Fatalf("期望没有错误，实际 %v", err)
		}

		got, err := repo.GetEventGroup(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Events) != 1 || got.State != state.Pending {
			t.Fatalf("得到 %+v", got)
		}
	})

	t.Run("seq 小于等于 0", func(t *testing.T) {
		_, _, addEvent := newAddEvent("e1")

		_, err := addEvent(ctx, id, 0, false, nil)
		if !errors.Is(err, event.ErrInvalidSequence) {
			t.Fatalf("期望 ErrInvalidSequence，实际 %v", err)
		}
	})

	t.Run("EventID 重复", func(t *testing.T) {
		_, _, addEvent := newAddEvent("m1")

		if _, err := addEvent(ctx, id, 1, false, []byte("x")); err != nil {
			t.Fatal(err)
		}
		_, err := addEvent(ctx, id, 2, false, []byte("x"))
		if !errors.Is(err, repository.ErrConflict) {
			t.Fatalf("期望 ErrConflict，实际 %v", err)
		}
	})

	t.Run("同 seq 相同内容", func(t *testing.T) {
		_, _, addEvent := newAddEvent("m1", "m2")

		if _, err := addEvent(ctx, id, 1, false, []byte("x")); err != nil {
			t.Fatal(err)
		}
		_, err := addEvent(ctx, id, 1, false, []byte("x"))
		if !errors.Is(err, repository.ErrAlreadyExists) {
			t.Fatalf("期望 ErrAlreadyExists，实际 %v", err)
		}
	})

	t.Run("同 seq 不同内容", func(t *testing.T) {
		_, _, addEvent := newAddEvent("m1", "m2")

		if _, err := addEvent(ctx, id, 1, false, []byte("x")); err != nil {
			t.Fatal(err)
		}
		_, err := addEvent(ctx, id, 1, false, []byte("y"))
		if !errors.Is(err, repository.ErrConflict) {
			t.Fatalf("期望 ErrConflict，实际 %v", err)
		}
	})
}
