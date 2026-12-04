package domain

import (
	"regexp"
	"testing"
)

func TestIsComplete(t *testing.T) {
	tests := []struct {
		name   string
		events []Event
		want   bool
	}{
		{
			name: "完整事件组",
			events: []Event{
				{Seq: 1},
				{Seq: 2},
				{Seq: 3, End: true},
			},
			want: true,
		},
		{
			name: "缺少中间序号",
			events: []Event{
				{Seq: 1},
				{Seq: 3, End: true},
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsComplete(tt.events); got != tt.want {
				t.Fatalf("IsComplete() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCanClaim(t *testing.T) {
	r, _ := regexp.Compile("test.*")
	tests := []struct {
		name   string
		events []Event
		rule   SubscriptionRule
		want   bool
	}{
		{
			name: "此队列有匹配规则，期望匹配成功",
			events: []Event{
				{QueueID: 1, GroupName: "test_123", Seq: 1, End: true},
			},
			rule: SubscriptionRule{1: {r}},
			want: true,
		},
		{
			name: "此队列有匹配规则，期望匹配失败",
			events: []Event{
				{QueueID: 1, GroupName: "example_123", Seq: 1, End: true},
			},
			rule: SubscriptionRule{1: {r}},
			want: false,
		},
		{
			name: "此队列无匹配规则，期望匹配失败",
			events: []Event{
				{QueueID: 1, GroupName: "test_123", Seq: 1, End: true},
			},
			rule: SubscriptionRule{0: {r}},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := CanClaim(tt.events, tt.rule); got != tt.want {
				t.Fatalf("CanClaim() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMarkProcessing(t *testing.T) {
	tests := []struct {
		name   string
		events []Event
		rule   SubscriptionRule
		hasErr bool
	}{
		{
			name: "都是Pending",
			events: []Event{
				{Seq: 1, State: StatePending},
				{Seq: 2, State: StatePending, End: true},
			},
			hasErr: false,
		},
		{
			name: "都是Failed",
			events: []Event{
				{Seq: 1, State: StateFailed},
				{Seq: 2, State: StateFailed, End: true},
			},
			hasErr: false,
		},
		{
			name: "都是Processing",
			events: []Event{
				{Seq: 1, State: StateProcessing},
				{Seq: 2, State: StateProcessing, End: true},
			},
			hasErr: true,
		},
		{
			name: "都是Success",
			events: []Event{
				{Seq: 1, State: StateSuccess},
				{Seq: 2, State: StateSuccess, End: true},
			},
			hasErr: true,
		},
		{
			name: "都是Dead",
			events: []Event{
				{Seq: 1, State: StateDead},
				{Seq: 2, State: StateDead, End: true},
			},
			hasErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := MarkProcessing(tt.events)
			if err != nil {
				if tt.hasErr {
					return
				}
				t.Fatalf("MarkProcessing() err = %v, but hoping there are no errors", err)
			}

			if tt.hasErr {
				t.Fatalf("MarkProcessing() there are actually no errors, yet one expects there to be some")
			}

			for _, event := range got {
				if event.State != StateProcessing {
					t.Fatalf("MarkProcessing() event = %v, but expected state %v", event, StateProcessing)
				}
			}
		})
	}
}

func TestCheckEventGroupIsValid(t *testing.T) {
	tests := []struct {
		name   string
		events []Event
		want   bool
	}{
		{
			name: "正常",
			events: []Event{
				{MessageID: "1", Seq: 1, State: StatePending, End: false},
				{MessageID: "2", Seq: 2, State: StatePending, End: false},
				{MessageID: "3", Seq: 3, State: StatePending, End: true},
			},
			want: true,
		},
		{
			name: "状态不一致",
			events: []Event{
				{MessageID: "1", Seq: 1, State: StatePending, End: false},
				{MessageID: "2", Seq: 2, State: StatePending, End: false},
				{MessageID: "3", Seq: 3, State: StateDead, End: true},
			},
			want: false,
		},
		{
			name: "队列不一致",
			events: []Event{
				{MessageID: "1", QueueID: 1, Seq: 1, State: StatePending, End: false},
				{MessageID: "2", QueueID: 2, Seq: 2, State: StatePending, End: false},
				{MessageID: "3", QueueID: 1, Seq: 3, State: StatePending, End: true},
			},
			want: false,
		},
		{
			name: "组名不一致",
			events: []Event{
				{MessageID: "1", QueueID: 1, GroupName: "1", Seq: 1, State: StatePending, End: false},
				{MessageID: "2", QueueID: 1, GroupName: "2", Seq: 2, State: StatePending, End: false},
				{MessageID: "3", QueueID: 1, GroupName: "1", Seq: 3, State: StatePending, End: true},
			},
			want: false,
		},
		{
			name: "有重复的MessageID",
			events: []Event{
				{MessageID: "1", QueueID: 1, GroupName: "1", Seq: 1, State: StatePending, End: false},
				{MessageID: "2", QueueID: 1, GroupName: "1", Seq: 2, State: StatePending, End: false},
				{MessageID: "1", QueueID: 1, GroupName: "1", Seq: 3, State: StatePending, End: true},
			},
			want: false,
		},
		{
			name: "有重复的Seq",
			events: []Event{
				{MessageID: "1", QueueID: 1, GroupName: "1", Seq: 3, State: StatePending, End: false},
				{MessageID: "2", QueueID: 1, GroupName: "1", Seq: 2, State: StatePending, End: false},
				{MessageID: "1", QueueID: 1, GroupName: "1", Seq: 3, State: StatePending, End: true},
			},
			want: false,
		},
		{
			name: "有重复的End == true",
			events: []Event{
				{MessageID: "1", QueueID: 1, GroupName: "1", Seq: 1, State: StatePending, End: true},
				{MessageID: "2", QueueID: 1, GroupName: "1", Seq: 2, State: StatePending, End: false},
				{MessageID: "3", QueueID: 1, GroupName: "1", Seq: 3, State: StatePending, End: true},
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := CheckEventGroupIsValid(tt.events); got != tt.want {
				t.Fatalf("CheckEventGroupIsValid() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestApplyResult(t *testing.T) {
	type want struct {
		canApply bool
		state    State
	}
	tests := []struct {
		name    string
		events  []Event
		success bool
		want
	}{
		{
			name: "成功转入Success",
			events: []Event{
				{MessageID: "1", Seq: 1, State: StateProcessing, End: false},
				{MessageID: "2", Seq: 2, State: StateProcessing, End: false},
				{MessageID: "3", Seq: 3, State: StateProcessing, End: true},
			},
			success: true,
			want:    want{true, StateSuccess},
		},
		{
			name: "失败转入Failed",
			events: []Event{
				{MessageID: "1", Seq: 1, State: StateProcessing, End: false},
				{MessageID: "2", Seq: 2, State: StateProcessing, End: false},
				{MessageID: "3", Seq: 3, State: StateProcessing, End: true},
			},
			success: false,
			want:    want{true, StateFailed},
		},
		{
			name: "失败转入Dead",
			events: []Event{
				{MessageID: "1", Seq: 1, Retry: 1, State: StateProcessing, End: false},
				{MessageID: "2", Seq: 2, Retry: 1, State: StateProcessing, End: false},
				{MessageID: "3", Seq: 3, Retry: 1, State: StateProcessing, End: true},
			},
			success: false,
			want:    want{true, StateDead},
		},
		{
			name: "Success不能转为Failed",
			events: []Event{
				{MessageID: "1", Seq: 1, State: StateSuccess, End: false},
				{MessageID: "2", Seq: 2, State: StateSuccess, End: false},
				{MessageID: "3", Seq: 3, State: StateSuccess, End: true},
			},
			success: false,
			want:    want{canApply: false},
		},
		{
			name: "Success不能转为Dead",
			events: []Event{
				{MessageID: "1", Seq: 1, Retry: 1, State: StateSuccess, End: false},
				{MessageID: "2", Seq: 2, Retry: 1, State: StateSuccess, End: false},
				{MessageID: "3", Seq: 3, Retry: 1, State: StateSuccess, End: true},
			},
			success: false,
			want:    want{canApply: false},
		},
		{
			name: "Dead不能转为Failed",
			events: []Event{
				{MessageID: "1", Seq: 1, State: StateDead, End: false},
				{MessageID: "2", Seq: 2, State: StateDead, End: false},
				{MessageID: "3", Seq: 3, State: StateDead, End: true},
			},
			success: false,
			want:    want{canApply: false},
		},
		{
			name: "Dead不能转为Dead（实际上此处是幂等的，但是不会去尝试写数据库）",
			events: []Event{
				{MessageID: "1", Seq: 1, Retry: 1, State: StateDead, End: false},
				{MessageID: "2", Seq: 2, Retry: 1, State: StateDead, End: false},
				{MessageID: "3", Seq: 3, Retry: 1, State: StateDead, End: true},
			},
			success: false,
			want:    want{canApply: false},
		},
		{
			name: "Success不能转为Success（实际上此处是幂等的，但是不会去尝试写数据库）",
			events: []Event{
				{MessageID: "1", Seq: 1, State: StateSuccess, End: false},
				{MessageID: "2", Seq: 2, State: StateSuccess, End: false},
				{MessageID: "3", Seq: 3, State: StateSuccess, End: true},
			},
			success: true,
			want:    want{canApply: false},
		},
		{
			name: "Dead不能转为Success",
			events: []Event{
				{MessageID: "1", Seq: 1, Retry: 1, State: StateDead, End: false},
				{MessageID: "2", Seq: 2, Retry: 1, State: StateDead, End: false},
				{MessageID: "3", Seq: 3, Retry: 1, State: StateDead, End: true},
			},
			success: true,
			want:    want{canApply: false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ApplyResult(tt.events, tt.success, 1)
			if err != nil {
				if !tt.want.canApply {
					return
				}
				t.Fatalf("ApplyResult() canApply = false, want true")
			}

			if !tt.want.canApply {
				t.Fatalf("ApplyResult() canApply = true, want false")
			}

			for _, event := range got {
				if event.State != tt.want.state {
					t.Fatalf("ApplyResult() state = %s, want %s", event.State, tt.want.state)
				}
			}
		})
	}
}
