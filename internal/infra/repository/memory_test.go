package repository

import (
	"context"
	"reflect"
	"testing"

	"github.com/SumengQAQ/light-mq/internal/domain"
)

func TestFindClaimableGroup(t *testing.T) {
	tests := []struct {
		name       string
		memoryRepo MemoryRepo
		want       domain.EventGroup
		err        error
	}{
		{
			name: "没有收集齐的事件组",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {MessageID: "1", QueueID: 1, GroupName: "group1", Seq: 1, End: false},
					PK(2): {MessageID: "2", QueueID: 1, GroupName: "group1", Seq: 2, End: false},
					PK(3): {MessageID: "3", QueueID: 2, GroupName: "group1", Seq: 1, End: false},
					PK(4): {MessageID: "4", QueueID: 1, GroupName: "group2", Seq: 1, End: false},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {QueueID: 1, GroupName: "group1", Amount: 3, End: false},
					PK(2): {QueueID: 2, GroupName: "group1", Amount: 1, End: false},
					PK(3): {QueueID: 1, GroupName: "group2", Amount: 1, End: false},
				},
				eventTableNextPK:      5,
				eventStateTableNextPK: 4,
				eventStateTableLocked: map[PK]struct{}{},
			},
			want: domain.EventGroup{},
			err:  NoEventGroupAvailableError{},
		},
		{
			name: "有一个收集齐的事件组",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {MessageID: "1", QueueID: 1, GroupName: "group1", Seq: 1, End: false},
					PK(2): {MessageID: "2", QueueID: 1, GroupName: "group1", Seq: 2, End: false},
					PK(3): {MessageID: "3", QueueID: 1, GroupName: "group1", Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    3,
						State:     domain.StatePending,
						Retry:     0,
						End:       true,
						EndSeq:    3,
					},
				},
				eventTableNextPK:      4,
				eventStateTableNextPK: 2,
				eventStateTableLocked: map[PK]struct{}{},
			},
			want: domain.EventGroup{
				QueueID:   1,
				GroupName: "group1",
				Events: []domain.Event{
					{MessageID: "1", QueueID: 1, GroupName: "group1", Seq: 1, End: false},
					{MessageID: "2", QueueID: 1, GroupName: "group1", Seq: 2, End: false},
					{MessageID: "3", QueueID: 1, GroupName: "group1", Seq: 3, End: true},
				},
				State:  domain.StatePending,
				Retry:  0,
				End:    true,
				EndSeq: 3,
			},
			err: nil,
		},
		{
			name: "不会收集处于Processing状态的事件组",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {MessageID: "1", QueueID: 1, GroupName: "group1", Seq: 1, End: false},
					PK(2): {MessageID: "2", QueueID: 1, GroupName: "group1", Seq: 2, End: false},
					PK(3): {MessageID: "3", QueueID: 1, GroupName: "group1", Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    3,
						State:     domain.StateProcessing,
						Retry:     0,
						End:       true,
						EndSeq:    3,
					},
				},
				eventTableNextPK:      4,
				eventStateTableNextPK: 2,
				eventStateTableLocked: map[PK]struct{}{},
			},
			want: domain.EventGroup{},
			err:  NoEventGroupAvailableError{},
		},
		{
			name: "不会收集处于Success状态的事件组",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {MessageID: "1", QueueID: 1, GroupName: "group1", Seq: 1, End: false},
					PK(2): {MessageID: "2", QueueID: 1, GroupName: "group1", Seq: 2, End: false},
					PK(3): {MessageID: "3", QueueID: 1, GroupName: "group1", Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    3,
						State:     domain.StateSuccess,
						Retry:     0,
						End:       true,
						EndSeq:    3,
					},
				},
				eventTableNextPK:      4,
				eventStateTableNextPK: 2,
				eventStateTableLocked: map[PK]struct{}{},
			},
			want: domain.EventGroup{},
			err:  NoEventGroupAvailableError{},
		},
		{
			name: "不会收集处于Dead状态的事件组",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {MessageID: "1", QueueID: 1, GroupName: "group1", Seq: 1, End: false},
					PK(2): {MessageID: "2", QueueID: 1, GroupName: "group1", Seq: 2, End: false},
					PK(3): {MessageID: "3", QueueID: 1, GroupName: "group1", Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    3,
						State:     domain.StateDead,
						Retry:     0,
						End:       true,
						EndSeq:    3,
					},
				},
				eventTableNextPK:      4,
				eventStateTableNextPK: 2,
				eventStateTableLocked: map[PK]struct{}{},
			},
			want: domain.EventGroup{},
			err:  NoEventGroupAvailableError{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			got, err := tt.memoryRepo.FindClaimableGroup(ctx, 1)

			if reflect.TypeOf(err) != reflect.TypeOf(tt.err) {
				t.Fatalf("期望类型 %T, 实际类型 %T", tt.err, err)
			}
			if err != nil || tt.err != nil {
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("FindClaimableGroup() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestAddNewEvent(t *testing.T) {
	tests := []struct {
		name                string
		memoryRepo          MemoryRepo
		event               domain.Event
		wantEventGroupState EventGroupStateDB
		err                 error
	}{
		{
			name: "唯一键冲突",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {MessageID: "1"},
				},
				eventTableNextPK: 2,
			},
			event: domain.Event{MessageID: "1"},
			err:   UniqueKeyConflictError{},
		},
		{
			name: "非截止消息正常写入",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: false},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    1,
						State:     domain.StatePending,
						Retry:     0,
						End:       false,
						EndSeq:    0,
					},
				},
				eventTableNextPK:      2,
				eventStateTableNextPK: 2,
			},
			event: domain.Event{QueueID: 1, GroupName: "group1", MessageID: "2", Seq: 2, End: false},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    2,
				State:     domain.StatePending,
				Retry:     0,
				End:       false,
				EndSeq:    0,
			},
			err: nil,
		},
		{
			name: "截止消息正常写入，没清理之前事件的过程",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: false},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    1,
						State:     domain.StatePending,
						Retry:     0,
						End:       false,
						EndSeq:    0,
					},
				},
				eventTableNextPK:      2,
				eventStateTableNextPK: 2,
			},
			event: domain.Event{QueueID: 1, GroupName: "group1", MessageID: "2", Seq: 2, End: true},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    2,
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    2,
			},
			err: nil,
		},
		{
			name: "事件组已经截止后，可以补齐Seq更小的事件",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: false},
					PK(2): {QueueID: 1, GroupName: "group1", MessageID: "2", Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    2,
						State:     domain.StatePending,
						Retry:     0,
						End:       true,
						EndSeq:    3,
					},
				},
				eventTableNextPK:      3,
				eventStateTableNextPK: 2,
			},
			event: domain.Event{QueueID: 1, GroupName: "group1", MessageID: "3", Seq: 2, End: false},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    3,
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    3,
			},
			err: nil,
		},
		{
			name: "事件组已经截止后，不能写入Seq更大的事件",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: false},
					PK(2): {QueueID: 1, GroupName: "group1", MessageID: "2", Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    2,
						State:     domain.StatePending,
						Retry:     0,
						End:       true,
						EndSeq:    3,
					},
				},
				eventTableNextPK:      3,
				eventStateTableNextPK: 2,
			},
			event: domain.Event{QueueID: 1, GroupName: "group1", MessageID: "3", Seq: 4, End: false},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    2,
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    3,
			},
			err: EventSeqOverflowError{},
		},
		{
			name: "事件组已经截止后，不能写入另一个截止事件",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: false},
					PK(2): {QueueID: 1, GroupName: "group1", MessageID: "2", Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    2,
						State:     domain.StatePending,
						Retry:     0,
						End:       true,
						EndSeq:    3,
					},
				},
				eventTableNextPK:      3,
				eventStateTableNextPK: 2,
			},
			event: domain.Event{QueueID: 1, GroupName: "group1", MessageID: "3", Seq: 2, End: true},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    2,
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    3,
			},
			err: DuplicateEndEventError{},
		},
		{
			name: "事件组已经集齐后，无法写入任何事件（Seq更小）",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: false},
					PK(2): {QueueID: 1, GroupName: "group1", MessageID: "2", Seq: 2, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    2,
						State:     domain.StatePending,
						Retry:     0,
						End:       true,
						EndSeq:    2,
					},
				},
				eventTableNextPK:      3,
				eventStateTableNextPK: 2,
			},
			event: domain.Event{QueueID: 1, GroupName: "group1", MessageID: "3", Seq: 1, End: false},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    2,
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    3,
			},
			err: UniqueKeyConflictError{},
		},
		{
			name: "事件组已经集齐后，无法写入任何事件（Seq更大）",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: false},
					PK(2): {QueueID: 1, GroupName: "group1", MessageID: "2", Seq: 2, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    2,
						State:     domain.StatePending,
						Retry:     0,
						End:       true,
						EndSeq:    2,
					},
				},
				eventTableNextPK:      3,
				eventStateTableNextPK: 2,
			},
			event: domain.Event{QueueID: 1, GroupName: "group1", MessageID: "3", Seq: 3, End: false},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    2,
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    3,
			},
			err: EventSeqOverflowError{},
		},
		{
			name: "新的事件组（未截止）",
			memoryRepo: MemoryRepo{
				eventTable:            map[PK]EventDB{},
				eventGroupStateTable:  map[PK]EventGroupStateDB{},
				eventTableNextPK:      1,
				eventStateTableNextPK: 1,
			},
			event: domain.Event{QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: false},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    1,
				State:     domain.StatePending,
				Retry:     0,
				End:       false,
				EndSeq:    0,
			},
			err: nil,
		},
		{
			name: "新的事件组（单条事件，已截止）",
			memoryRepo: MemoryRepo{
				eventTable:            map[PK]EventDB{},
				eventGroupStateTable:  map[PK]EventGroupStateDB{},
				eventTableNextPK:      1,
				eventStateTableNextPK: 1,
			},
			event: domain.Event{QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: true},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    1,
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    1,
			},
			err: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.memoryRepo.AddNewEvent(context.Background(), tt.event)
			if reflect.TypeOf(err) != reflect.TypeOf(tt.err) {
				t.Fatalf("期望类型 %T, 实际类型 %T", tt.err, err)
			}
			if err != nil || tt.err != nil {
				return
			}

			if !reflect.DeepEqual(tt.memoryRepo.eventGroupStateTable[PK(1)], tt.wantEventGroupState) {
				t.Fatalf(
					"AddNewEvent() 后状态得到 %v, 期望 %v",
					tt.memoryRepo.eventGroupStateTable[PK(1)],
					tt.wantEventGroupState,
				)
			}
		})
	}
}

func TestUpdateEventGroupState(t *testing.T) {
	tests := []struct {
		name                string
		memoryRepo          MemoryRepo
		eventGroup          domain.EventGroup
		wantEventGroupState EventGroupStateDB
		err                 error
	}{
		{
			name: "状态组不存在",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: true},
				},
				eventGroupStateTable:  map[PK]EventGroupStateDB{},
				eventTableNextPK:      2,
				eventStateTableNextPK: 1,
			},
			eventGroup: domain.EventGroup{
				GroupName: "group1",
				QueueID:   1,
				Events:    []domain.Event{{QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: true}},
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    1,
			},
			wantEventGroupState: EventGroupStateDB{},
			err:                 EventStateNotFoundError{},
		},
		{
			name: "直接更新，甚至Dead都能变成Pending",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    1,
						State:     domain.StateDead,
						Retry:     0,
						End:       true,
						EndSeq:    1,
					},
				},
				eventTableNextPK:      2,
				eventStateTableNextPK: 2,
			},
			eventGroup: domain.EventGroup{
				GroupName: "group1",
				QueueID:   1,
				Events:    []domain.Event{{QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: true}},
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    1,
			},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    1,
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    1,
			},
		},

		{
			name: "状态组不存在（事件表无数据）",
			memoryRepo: MemoryRepo{
				eventTable:            map[PK]EventDB{},
				eventGroupStateTable:  map[PK]EventGroupStateDB{},
				eventTableNextPK:      1,
				eventStateTableNextPK: 1,
			},
			eventGroup: domain.EventGroup{
				GroupName: "group1",
				QueueID:   1,
				Events:    []domain.Event{{QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: true}},
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    1,
			},
			wantEventGroupState: EventGroupStateDB{},
			err:                 EventStateNotFoundError{},
		},
		{
			name: "直接更新，甚至Dead都能变成Pending（事件表无数据）",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						QueueID:   1,
						GroupName: "group1",
						Amount:    1,
						State:     domain.StateDead,
						Retry:     0,
						End:       true,
						EndSeq:    1,
					},
				},
				eventTableNextPK:      1,
				eventStateTableNextPK: 2,
			},
			eventGroup: domain.EventGroup{
				GroupName: "group1",
				QueueID:   1,
				Events:    []domain.Event{{QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: true}},
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    1,
			},
			wantEventGroupState: EventGroupStateDB{
				QueueID:   1,
				GroupName: "group1",
				Amount:    1,
				State:     domain.StatePending,
				Retry:     0,
				End:       true,
				EndSeq:    1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.memoryRepo.UpdateEventGroupState(context.Background(), tt.eventGroup)
			if reflect.TypeOf(err) != reflect.TypeOf(tt.err) {
				t.Fatalf("期望类型 %T, 实际类型 %T", tt.err, err)
			}
			if err != nil || tt.err != nil {
				return
			}

			if !reflect.DeepEqual(tt.memoryRepo.eventGroupStateTable[PK(1)], tt.wantEventGroupState) {
				t.Fatalf(
					"UpdateEventGroupState() 后状态得到 %v, 期望 %v",
					tt.memoryRepo.eventGroupStateTable[PK(1)],
					tt.wantEventGroupState,
				)
			}
		})
	}
}

func TestGetEventGroup(t *testing.T) {
	tests := []struct {
		name       string
		memoryRepo MemoryRepo
		queueID    domain.QueueID
		groupName  domain.GroupName
		want       domain.EventGroup
		err        error
	}{
		{
			name:       "不存在这个事件组",
			memoryRepo: MemoryRepo{},
			queueID:    domain.QueueID(1),
			groupName:  domain.GroupName("group1"),
			want:       domain.EventGroup{},
			err:        EventStateNotFoundError{},
		},
		{
			name: "未截止的事件组也能获取",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: false},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {QueueID: 1, GroupName: "group1", Amount: 1, State: domain.StatePending, Retry: 0, End: false},
				},
				eventTableNextPK:      2,
				eventStateTableNextPK: 2,
			},
			queueID:   domain.QueueID(1),
			groupName: domain.GroupName("group1"),
			want: domain.EventGroup{
				QueueID:   1,
				GroupName: "group1",
				Events:    []domain.Event{{QueueID: 1, GroupName: "group1", MessageID: "1", Seq: 1, End: false}},
				State:     domain.StatePending,
				Retry:     0,
				End:       false,
				EndSeq:    0,
			},
			err: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.memoryRepo.GetEventGroup(context.Background(), tt.queueID, tt.groupName)
			
			if reflect.TypeOf(err) != reflect.TypeOf(tt.err) {
				t.Fatalf("期望类型 %T, 实际类型 %T", tt.err, err)
			}
			if err == nil || tt.err != nil {
				return
			}

			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("GetEventGroup() 后状态得到 %v, 期望 %v", got, tt.want)
			}
		})
	}
}
