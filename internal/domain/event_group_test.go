package domain

import (
	"reflect"
	"regexp"
	"testing"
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
				State: StateSuccess,
			},
			want: true,
		},
		{
			name: "死信是终态",
			eventGroup: EventGroup{
				State: StateDead,
			},
			want: true,
		},
		{
			name: "代收集不是终态",
			eventGroup: EventGroup{
				State: StatePending,
			},
			want: false,
		},
		{
			name: "处理中不是终态",
			eventGroup: EventGroup{
				State: StateProcessing,
			},
			want: false,
		},
		{
			name: "失败不是终态",
			eventGroup: EventGroup{
				State: StateFailed,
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
		rule       SubscriptionRule
		want       bool
	}{
		{
			name:       "没有事件，直接失败",
			eventGroup: EventGroup{QueueID: 1, GroupName: "test_123"},
			rule:       SubscriptionRule{1: {r}},
			want:       false,
		},
		{
			name:       "此队列有匹配规则，期望匹配成功",
			eventGroup: EventGroup{QueueID: 1, Events: []Event{{}}, GroupName: "test_123"},
			rule:       SubscriptionRule{1: {r}},
			want:       true,
		},
		{
			name:       "此队列有匹配规则，期望匹配失败",
			eventGroup: EventGroup{QueueID: 1, Events: []Event{{}}, GroupName: "example_123"},
			rule:       SubscriptionRule{1: {r}},
			want:       false,
		},
		{
			name:       "此队列无匹配规则，期望匹配失败",
			eventGroup: EventGroup{QueueID: 1, Events: []Event{{}}, GroupName: "test_123"},
			rule:       SubscriptionRule{0: {r}},
			want:       false,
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
		rule       SubscriptionRule
		err        error
	}{
		{
			name:       "没有事件",
			eventGroup: EventGroup{},
			err:        NoEventsInGroupError{},
		},
		{
			name: "Pending",
			eventGroup: EventGroup{
				Events: []Event{
					{Seq: 1},
					{Seq: 2, End: true},
				},
				State: StatePending,
			},
			err: nil,
		},
		{
			name: "Failed",
			eventGroup: EventGroup{
				Events: []Event{
					{Seq: 1},
					{Seq: 2, End: true},
				},
				State: StateFailed,
			},
			err: nil,
		},
		{
			name: "Processing",
			eventGroup: EventGroup{
				Events: []Event{
					{Seq: 1},
					{Seq: 2, End: true},
				},
				State: StateProcessing,
			},
			err: TransferError{},
		},
		{
			name: "Success",
			eventGroup: EventGroup{
				Events: []Event{
					{Seq: 1},
					{Seq: 2, End: true},
				},
				State: StateSuccess,
			},
			err: TransferError{},
		},
		{
			name: "Dead",
			eventGroup: EventGroup{
				Events: []Event{
					{Seq: 1},
					{Seq: 2, End: true},
				},
				State: StateDead,
			},
			err: TransferError{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.eventGroup.MarkProcessing()
			if reflect.TypeOf(err) != reflect.TypeOf(tt.err) {
				t.Fatalf("期望类型 %T, 实际类型 %T", tt.err, err)
			}
			if err != nil {
				return
			}

			if got.State != StateProcessing {
				t.Fatalf("MarkProcessing() got = %v, want %v", got.State, StateProcessing)
			}
		})
	}
}

func TestIsValid(t *testing.T) {
	tests := []struct {
		name       string
		eventGroup EventGroup
		err        error
	}{
		{
			name: "正常",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: false},
					{MessageID: "3", Seq: 3, End: true},
				},
			},
			err: nil,
		},
		{
			name: "有重复的Seq",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", QueueID: 1, GroupName: "1", Seq: 3, End: false},
					{MessageID: "2", QueueID: 1, GroupName: "1", Seq: 2, End: false},
					{MessageID: "1", QueueID: 1, GroupName: "1", Seq: 3, End: true},
				},
			},
			err: EventGroupIllegalError{},
		},
		{
			name: "有重复的End == true",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", QueueID: 1, GroupName: "1", Seq: 1, End: true},
					{MessageID: "2", QueueID: 1, GroupName: "1", Seq: 2, End: false},
					{MessageID: "3", QueueID: 1, GroupName: "1", Seq: 3, End: true},
				},
			},
			err: EventGroupIllegalError{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.eventGroup.IsValid()
			if reflect.TypeOf(got) != reflect.TypeOf(tt.err) {
				t.Fatalf("期望类型 %T, 实际类型 %T", tt.err, got)
			}
		})
	}
}

func TestApplyResult(t *testing.T) {
	type want struct {
		err   error
		state State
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
				Events: []Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: true},
				},
				State:  StateProcessing,
				Retry:  1,
				End:    true,
				EndSeq: 2,
			},
			success: true,
			want:    want{nil, StateSuccess},
		},
		{
			name: "失败转入Failed",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: true},
				},
				State:  StateProcessing,
				Retry:  0,
				End:    true,
				EndSeq: 2,
			},
			success: false,
			want:    want{nil, StateFailed},
		},
		{
			name: "失败转入Dead",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: true},
				},
				State:  StateProcessing,
				Retry:  1,
				End:    true,
				EndSeq: 2,
			},
			success: false,
			want:    want{nil, StateDead},
		},
		{
			name: "Success不能转为Failed",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: true},
				},
				State:  StateSuccess,
				Retry:  1,
				End:    true,
				EndSeq: 2,
			},
			success: false,
			want:    want{err: TransferError{}},
		},
		{
			name: "Success不能转为Dead",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: true},
				},
				State:  StateSuccess,
				Retry:  1,
				End:    true,
				EndSeq: 2,
			},
			success: false,
			want:    want{err: TransferError{}},
		},
		{
			name: "Dead不能转为Failed",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: true},
				},
				State:  StateDead,
				Retry:  1,
				End:    true,
				EndSeq: 2,
			},
			success: false,
			want:    want{err: TransferError{}},
		},
		{
			name: "Dead不能转为Dead（实际上此处是幂等的，但是不会去尝试写数据库）",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: true},
				},
				State:  StateDead,
				Retry:  1,
				End:    true,
				EndSeq: 2,
			},
			success: false,
			want:    want{err: TransferError{}},
		},
		{
			name: "Success不能转为Success（实际上此处是幂等的，但是不会去尝试写数据库）",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: true},
				},
				State:  StateSuccess,
				Retry:  1,
				End:    true,
				EndSeq: 2,
			},
			success: true,
			want:    want{err: TransferError{}},
		},
		{
			name: "Dead不能转为Success",
			eventGroup: EventGroup{
				Events: []Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: true},
				},
				State:  StateDead,
				Retry:  1,
				End:    true,
				EndSeq: 2,
			},
			success: true,
			want:    want{err: TransferError{}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.eventGroup.ApplyResult(tt.success, 1)

			if reflect.TypeOf(err) != reflect.TypeOf(tt.want.err) {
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
