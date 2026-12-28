package app

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/infra/repository"
)

func TestSubmitServiceAddEvent(t *testing.T) {
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group1"}
	ctx := context.Background()

	newService := func() (*repository.MemoryRepo, *mockTime, SubmitService) {
		repo := repository.NewMemoryRepo()
		mt := &mockTime{now: time.Now()}
		svc := NewSubmitService(
			repo,
			repository.MemoryTransactionManager{},
			mt,
			1,
			5*time.Millisecond,
			newTestLogger(),
			nil,
		)
		return repo, mt, svc
	}

	t.Run("正常写入", func(t *testing.T) {
		repo, _, svc := newService()

		if err := svc.AddEvent(ctx, "m1", id, 1, true, []byte("x"), time.Second); err != nil {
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
		_, _, svc := newService()

		err := svc.AddEvent(ctx, "m1", id, 0, false, nil, time.Second)
		if !errors.Is(err, event.ErrInvalidSequence) {
			t.Fatalf("期望 ErrInvalidSequence，实际 %v", err)
		}
	})

	t.Run("EventID 重复", func(t *testing.T) {
		_, _, svc := newService()

		if err := svc.AddEvent(ctx, "m1", id, 1, false, []byte("x"), time.Second); err != nil {
			t.Fatal(err)
		}
		err := svc.AddEvent(ctx, "m1", id, 2, false, []byte("x"), time.Second)
		if !errors.Is(err, repository.ErrConflict) {
			t.Fatalf("期望 ErrConflict，实际 %v", err)
		}
	})

	t.Run("同 seq 相同内容", func(t *testing.T) {
		_, _, svc := newService()

		if err := svc.AddEvent(ctx, "m1", id, 1, false, []byte("x"), time.Second); err != nil {
			t.Fatal(err)
		}
		err := svc.AddEvent(ctx, "m2", id, 1, false, []byte("x"), time.Second)
		if !errors.Is(err, repository.ErrAlreadyExists) {
			t.Fatalf("期望 ErrAlreadyExists，实际 %v", err)
		}
	})

	t.Run("同 seq 不同内容", func(t *testing.T) {
		_, _, svc := newService()

		if err := svc.AddEvent(ctx, "m1", id, 1, false, []byte("x"), time.Second); err != nil {
			t.Fatal(err)
		}
		err := svc.AddEvent(ctx, "m2", id, 1, false, []byte("y"), time.Second)
		if !errors.Is(err, repository.ErrConflict) {
			t.Fatalf("期望 ErrConflict，实际 %v", err)
		}
	})
}

func TestSubmitServiceScan(t *testing.T) {
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group1"}

	repo := repository.NewMemoryRepo()
	mt := &mockTime{now: time.Now()}
	if err := repo.AddNewEvent(ctx, mustEvent(t, "m1", id, 1, true), mt); err != nil {
		t.Fatal(err)
	}

	subscriptions := []subscription.HandlerSubscription{
		{
			Rule: subscription.Rule{
				QueueIDs: []types.QueueID{types.QueueID(1)},
				Regexp:   regexp.MustCompile("group1"),
			},
			Send: func(ctx context.Context, data any) error { return nil },
		},
	}

	svc := NewSubmitService(
		repo,
		repository.MemoryTransactionManager{},
		mt,
		1,
		5*time.Millisecond,
		newTestLogger(),
		subscriptions,
	)

	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- svc.ScanAndSubmit(scanCtx)
	}()

	waitForGroupState(t, repo, id, state.Processing)

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Scan() = %v", err)
	}
}

func mustEvent(
	t *testing.T,
	eventID string,
	id event_group_id.EventGroupID,
	seq int,
	end bool,
) event.Event {
	t.Helper()

	ev, err := event.NewEvent(
		types.EventID(eventID),
		id,
		seq,
		end,
		[]byte("payload"),
	)
	if err != nil {
		t.Fatal(err)
	}
	return ev
}
