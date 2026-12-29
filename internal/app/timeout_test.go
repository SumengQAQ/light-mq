package app

import (
	"context"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/infra/repository"
)

func TestTimeoutServiceHandlePendingTimeout(t *testing.T) {
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group1"}

	repo := repository.NewMemoryRepo()
	mt := &mockTime{now: time.Now()}
	if err := repo.AddNewEvent(ctx, mustEvent(t, "m1", id, 1, false), mt); err != nil {
		t.Fatal(err)
	}

	mt.now = mt.now.Add(10 * time.Second)

	svc := NewTimeoutService(
		repo,
		&repository.MemoryTransactionManager{},
		mt,
		5*time.Millisecond,
		5*time.Second,
		5*time.Second,
		2,
		newTestLogger(),
	)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- svc.HandlePendingTimeout(runCtx)
	}()

	waitForGroupState(t, repo, id, state.Dead)

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("HandlePendingTimeout() = %v", err)
	}
}

func TestTimeoutServiceHandleProcessingTimeout(t *testing.T) {
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group1"}

	repo := repository.NewMemoryRepo()
	mt := &mockTime{now: time.Now()}
	mustCreateGroup(t, repo, mt, id)
	mustSetGroupState(t, repo, mt, id, state.Processing, 0)

	mt.now = mt.now.Add(10 * time.Second)

	svc := NewTimeoutService(
		repo,
		&repository.MemoryTransactionManager{},
		mt,
		5*time.Millisecond,
		5*time.Second,
		5*time.Second,
		2,
		newTestLogger(),
	)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- svc.HandleProcessingTimeout(runCtx)
	}()

	waitForGroupState(t, repo, id, state.Failed)

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("HandleProcessingTimeout() = %v", err)
	}
}

func TestTimeoutServiceHandleUnreachedTimeout(t *testing.T) {
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group1"}

	repo := repository.NewMemoryRepo()
	mt := &mockTime{now: time.Now()}

	ev, err := event.NewEvent(types.EventID("e1"), id, 2, false, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.AddNewEvent(ctx, ev, mt); err != nil {
		t.Fatal(err)
	}
	if err := repo.EnableEventTimer(ctx, id, mt, 2, time.Second); err != nil {
		t.Fatal(err)
	}

	mt.now = mt.now.Add(10 * time.Second)

	svc := NewTimeoutService(
		repo,
		&repository.MemoryTransactionManager{},
		mt,
		5*time.Millisecond,
		5*time.Second,
		5*time.Second,
		2,
		newTestLogger(),
	)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- svc.HandleUnreachedTimeout(runCtx)
	}()

	waitForGroupState(t, repo, id, state.Dead)

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("HandleUnreachedTimeout() = %v", err)
	}
}
