package event_group

import (
	"errors"
	"regexp"
	"testing"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
)

func TestIsTerminal(t *testing.T) {
	tests := []struct {
		name       string
		eventGroup EventGroup
		want       bool
	}{
		{
			name: "成功是终态",
			eventGroup: EventGroup{
				State: state.Success,
			},
			want: true,
		},
		{
			name: "死信是终态",
			eventGroup: EventGroup{
				State: state.Dead,
			},
			want: true,
		},
		{
			name: "异常是终态",
			eventGroup: EventGroup{
				State: state.Success,
			},
			want: true,
		},
		{
			name: "代收集不是终态",
			eventGroup: EventGroup{
				State: state.Pending,
			},
			want: false,
		},
		{
			name: "处理中不是终态",
			eventGroup: EventGroup{
				State: state.Processing,
			},
			want: false,
		},
		{
			name: "失败不是终态",
			eventGroup: EventGroup{
				State: state.Failed,
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.eventGroup.IsTerminal(); got != tt.want {
				t.Fatalf("IsTerminal() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCanClaim(t *testing.T) {
	r, _ := regexp.Compile("test.*")
	tests := []struct {
		name       string
		eventGroup EventGroup
		rule       types.SubscriptionRule
		want       bool
	}{
		{
			name: "没有事件，直接失败",
			eventGroup: EventGroup{
				EventGroupID: event_group_id.EventGroupID{
					QueueID:   1,
					GroupName: "test_123",
				},
			},
			rule: types.SubscriptionRule{1: {r}},
			want: false,
		},
		{
			name: "此队列有匹配规则，期望匹配成功",
			eventGroup: EventGroup{
				EventGroupID: event_group_id.EventGroupID{
					QueueID:   1,
					GroupName: "test_123",
				},
				Events: []event.Event{{}},
			},
			rule: types.SubscriptionRule{1: {r}},
			want: true,
		},
		{
			name: "此队列有匹配规则，期望匹配失败",
			eventGroup: EventGroup{
				EventGroupID: event_group_id.EventGroupID{
					QueueID:   1,
					GroupName: "example_123",
				},
				Events: []event.Event{{}},
			},
			rule: types.SubscriptionRule{1: {r}},
			want: false,
		},
		{
			name: "此队列无匹配规则，期望匹配失败",
			eventGroup: EventGroup{
				EventGroupID: event_group_id.EventGroupID{
					QueueID:   1,
					GroupName: "test_123",
				},
				Events: []event.Event{{}},
			},
			rule: types.SubscriptionRule{0: {r}},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.eventGroup.CanClaim(tt.rule); got != tt.want {
				t.Fatalf("CanClaim() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMarkProcessing(t *testing.T) {
	tests := []struct {
		name       string
		eventGroup EventGroup
		rule       types.SubscriptionRule
		err        error
	}{
		{
			name: "Pending",
			eventGroup: EventGroup{
				Events: []event.Event{
					{Seq: 1},
					{Seq: 2, End: true},
				},
				State: state.Pending,
			},
			err: nil,
		},
		{
			name: "Failed",
			eventGroup: EventGroup{
				Events: []event.Event{
					{Seq: 1},
					{Seq: 2, End: true},
				},
				State: state.Failed,
			},
			err: nil,
		},
		{
			name: "Processing",
			eventGroup: EventGroup{
				Events: []event.Event{
					{Seq: 1},
					{Seq: 2, End: true},
				},
				State: state.Processing,
			},
			err: state.ErrInvalidStateTransition,
		},
		{
			name: "Success",
			eventGroup: EventGroup{
				Events: []event.Event{
					{Seq: 1},
					{Seq: 2, End: true},
				},
				State: state.Success,
			},
			err: state.ErrInvalidStateTransition,
		},
		{
			name: "Dead",
			eventGroup: EventGroup{
				Events: []event.Event{
					{Seq: 1},
					{Seq: 2, End: true},
				},
				State: state.Dead,
			},
			err: state.ErrInvalidStateTransition,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.eventGroup.MarkProcessing()
			if !errors.Is(err, tt.err) {
				t.Fatalf("期望类型 %T, 实际类型 %T", tt.err, err)
			}
			if err != nil {
				return
			}

			if got.State != state.Processing {
				t.Fatalf("MarkProcessing() got = %v, want %v", got.State, state.Processing)
			}
		})
	}
}

func TestApplyResult(t *testing.T) {
	type want struct {
		err   error
		state state.State
	}
	tests := []struct {
		name       string
		eventGroup EventGroup
		success    bool
		want
	}{
		{
			name: "成功转入Success",
			eventGroup: EventGroup{
				Events: []event.Event{
					{EventID: "1", Seq: 1, End: false},
					{EventID: "2", Seq: 2, End: true},
				},
				State: state.Processing,
				Retry: 1,
			},
			success: true,
			want:    want{nil, state.Success},
		},
		{
			name: "失败转入Failed",
			eventGroup: EventGroup{
				Events: []event.Event{
					{EventID: "1", Seq: 1, End: false},
					{EventID: "2", Seq: 2, End: true},
				},
				State: state.Processing,
				Retry: 0,
			},
			success: false,
			want:    want{nil, state.Failed},
		},
		{
			name: "失败转入Dead",
			eventGroup: EventGroup{
				Events: []event.Event{
					{EventID: "1", Seq: 1, End: false},
					{EventID: "2", Seq: 2, End: true},
				},
				State: state.Processing,
				Retry: 1,
			},
			success: false,
			want:    want{nil, state.Dead},
		},
		{
			name: "Success不能转为Failed",
			eventGroup: EventGroup{
				Events: []event.Event{
					{EventID: "1", Seq: 1, End: false},
					{EventID: "2", Seq: 2, End: true},
				},
				State: state.Success,
				Retry: 1,
			},
			success: false,
			want:    want{err: state.ErrInvalidStateTransition},
		},
		{
			name: "Success不能转为Dead",
			eventGroup: EventGroup{
				Events: []event.Event{
					{EventID: "1", Seq: 1, End: false},
					{EventID: "2", Seq: 2, End: true},
				},
				State: state.Success,
				Retry: 1,
			},
			success: false,
			want:    want{err: state.ErrInvalidStateTransition},
		},
		{
			name: "Dead不能转为Failed",
			eventGroup: EventGroup{
				Events: []event.Event{
					{EventID: "1", Seq: 1, End: false},
					{EventID: "2", Seq: 2, End: true},
				},
				State: state.Dead,
				Retry: 1,
			},
			success: false,
			want:    want{err: state.ErrInvalidStateTransition},
		},
		{
			name: "Dead不能转为Dead（实际上此处是幂等的，但是不会去尝试写数据库）",
			eventGroup: EventGroup{
				Events: []event.Event{
					{EventID: "1", Seq: 1, End: false},
					{EventID: "2", Seq: 2, End: true},
				},
				State: state.Dead,
				Retry: 1,
			},
			success: false,
			want:    want{err: state.ErrInvalidStateTransition},
		},
		{
			name: "Success不能转为Success（实际上此处是幂等的，但是不会去尝试写数据库）",
			eventGroup: EventGroup{
				Events: []event.Event{
					{EventID: "1", Seq: 1, End: false},
					{EventID: "2", Seq: 2, End: true},
				},
				State: state.Success,
				Retry: 1,
			},
			success: true,
			want:    want{err: state.ErrInvalidStateTransition},
		},
		{
			name: "Dead不能转为Success",
			eventGroup: EventGroup{
				Events: []event.Event{
					{EventID: "1", Seq: 1, End: false},
					{EventID: "2", Seq: 2, End: true},
				},
				State: state.Dead,
				Retry: 1,
			},
			success: true,
			want:    want{err: state.ErrInvalidStateTransition},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.eventGroup.ApplyResult(tt.success, 1)

			if !errors.Is(err, tt.want.err) {
				t.Fatalf("期望类型 %T, 实际类型 %T", tt.want.err, err)
			}
			if err != nil || tt.want.err != nil {
				return
			}

			if got.State != tt.want.state {
				t.Fatalf("ApplyResult() state = %s, want %s", got.State, tt.want.state)
			}
		})
	}
}
