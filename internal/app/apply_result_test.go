package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/infra/repository"
)

func mustCreateGroup(
	t *testing.T,
	repo *repository.MemoryRepo,
	mt *mockTime,
	id event_group_id.EventGroupID,
) {
	t.Helper()

	ev, err := event.NewEvent("m1", id, 1, true, []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.AddNewEvent(context.Background(), ev, mt); err != nil {
		t.Fatal(err)
	}
}

func mustSetGroupState(
	t *testing.T,
	repo *repository.MemoryRepo,
	mt *mockTime,
	id event_group_id.EventGroupID,
	state state.State,
	retry int,
) {
	t.Helper()

	group, err := repo.GetEventGroup(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	group.State = state
	group.Retry = retry
	if err := repo.UpdateEventGroupState(context.Background(), group, mt); err != nil {
		t.Fatal(err)
	}
}

func TestApplyResultServiceHandleResult(t *testing.T) {
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group1"}

	tests := []struct {
		name      string
		from      state.State
		retry     int
		success   bool
		maxRetry  int
		wantState state.State
		wantRetry int
		wantErr   error
	}{
		{
			name:      "Processing 返回成功进入 Success",
			from:      state.Processing,
			retry:     0,
			success:   true,
			maxRetry:  2,
			wantState: state.Success,
			wantRetry: 0,
		},
		{
			name:      "Processing 返回失败未到上限进入 Failed",
			from:      state.Processing,
			retry:     0,
			success:   false,
			maxRetry:  2,
			wantState: state.Failed,
			wantRetry: 1,
		},
		{
			name:      "Processing 返回失败达到上限进入 Dead",
			from:      state.Processing,
			retry:     2,
			success:   false,
			maxRetry:  2,
			wantState: state.Dead,
			wantRetry: 2,
		},
		{
			name:      "终态组不处理直接拒绝",
			from:      state.Success,
			retry:     0,
			success:   true,
			maxRetry:  2,
			wantState: state.Success,
			wantRetry: 0,
			wantErr:   repository.ErrNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := repository.NewMemoryRepo()
			mt := &mockTime{now: time.Now()}
			mustCreateGroup(t, repo, mt, id)
			mustSetGroupState(t, repo, mt, id, tt.from, tt.retry)

			svc := NewApplyResultService(
				repo,
				&repository.MemoryTransactionManager{},
				mt,
				tt.maxRetry,
				newTestLogger(),
			)

			state, err := svc.HandleResult(context.Background(), result.Result{
				EventGroupID: id,
				Success:      tt.success,
			})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("期望错误 %v，实际 %v", tt.wantErr, err)
			}
			if tt.wantErr != nil {
				return
			}

			got, err := repo.GetEventGroup(context.Background(), id)
			if err != nil {
				t.Fatal(err)
			}
			if state != got.State {
				t.Fatalf(
					"状态 %v 与 %v 不一致",
					state, got.State,
				)
			}
			if got.State != tt.wantState || got.Retry != tt.wantRetry {
				t.Fatalf(
					"状态 %v retry %d，期望 %v retry %d",
					got.State, got.Retry, tt.wantState, tt.wantRetry,
				)
			}
		})
	}
}
