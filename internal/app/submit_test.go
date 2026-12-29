package app

import (
	"context"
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
			Send: func(ctx context.Context, data []byte) error { return nil },
		},
	}

	svc := NewSubmitService(
		repo,
		&repository.MemoryTransactionManager{},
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
