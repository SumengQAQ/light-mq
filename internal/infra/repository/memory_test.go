package repository

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain"
)

type RealTime struct{}

func (r RealTime) Now() time.Time {
	return time.Now()
}

type MockTime struct {
	now time.Time
}

func (m MockTime) Now() time.Time {
	return m.now
}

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
					PK(1): {
						MessageID: "1",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 1,
						End: false,
					},
					PK(2): {
						MessageID: "2",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 2,
						End: false,
					},
					PK(3): {
						MessageID: "3",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   2,
							GroupName: "group1",
						},
						Seq: 1,
						End: false,
					},
					PK(4): {
						MessageID: "4",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group2",
						},
						Seq: 1,
						End: false,
					},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Amount: 3,
						End:    false,
					},
					PK(2): {
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   2,
							GroupName: "group1",
						},
						Amount: 1,
						End:    false,
					},
					PK(3): {
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group2",
						},
						Amount: 1,
						End:    false,
					},
				},
				eventTableNextPK:      5,
				eventStateTableNextPK: 4,
			},
			want: domain.EventGroup{},
			err:  NoEventGroupAvailableError{},
		},
		{
			name: "有一个收集齐的事件组",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {
						MessageID: "1",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 1,
						End: false,
					},
					PK(2): {
						MessageID: "2",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 2,
						End: false,
					},
					PK(3): {
						MessageID: "3",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 3,
						End: true,
					},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Amount: 3,
						State:  domain.StatePending,
						Retry:  0,
						End:    true,
						EndSeq: 3,
					},
				},
				eventTableNextPK:      4,
				eventStateTableNextPK: 2,
			},
			want: domain.EventGroup{
				EventGroupIdentifier: domain.EventGroupIdentifier{
					QueueID:   1,
					GroupName: "group1",
				},
				Events: []domain.Event{
					{
						MessageID: "1",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 1,
						End: false,
					},
					{
						MessageID: "2",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 2,
						End: false,
					},
					{
						MessageID: "3",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 3,
						End: true,
					},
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
					PK(1): {
						MessageID: "1",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 1,
						End: false,
					},
					PK(2): {
						MessageID: "2",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 2,
						End: false,
					},
					PK(3): {
						MessageID: "3",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 3,
						End: true,
					},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Amount: 3,
						State:  domain.StateProcessing,
						Retry:  0,
						End:    true,
						EndSeq: 3,
					},
				},
				eventTableNextPK:      4,
				eventStateTableNextPK: 2,
			},
			want: domain.EventGroup{},
			err:  NoEventGroupAvailableError{},
		},
		{
			name: "不会收集处于Success状态的事件组",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {
						MessageID: "1",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 1,
						End: false,
					},
					PK(2): {
						MessageID: "2",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 2,
						End: false,
					},
					PK(3): {
						MessageID: "3",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 3,
						End: true,
					},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Amount: 3,
						State:  domain.StateSuccess,
						Retry:  0,
						End:    true,
						EndSeq: 3,
					},
				},
				eventTableNextPK:      4,
				eventStateTableNextPK: 2,
			},
			want: domain.EventGroup{},
			err:  NoEventGroupAvailableError{},
		},
		{
			name: "不会收集处于Dead状态的事件组",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {
						MessageID: "1",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 1,
						End: false,
					},
					PK(2): {
						MessageID: "2",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 2,
						End: false,
					},
					PK(3): {
						MessageID: "3",
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Seq: 3,
						End: true,
					},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						EventGroupIdentifier: domain.EventGroupIdentifier{
							QueueID:   1,
							GroupName: "group1",
						},
						Amount: 3,
						State:  domain.StateDead,
						Retry:  0,
						End:    true,
						EndSeq: 3,
					},
				},
				eventTableNextPK:      4,
				eventStateTableNextPK: 2,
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
	var test []struct {
		name                string
		memoryRepo          MemoryRepo
		canGetNow           domain.CanGetNow
		event               domain.Event
		wantEventGroupState EventGroupStateDB
	}
	mockTime := MockTime{now: time.Now()}

	t.Run("唯一键冲突", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTable: map[PK]EventDB{
				PK(1): {MessageID: "1"},
			},
			eventTableNextPK: 2,
		}
		wantErr := UniqueKeyConflictError{}
		err := memoryRepo.AddNewEvent(context.Background(), domain.Event{MessageID: "1"}, mockTime)
		if reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
			t.Fatalf("期望类型 %T, 实际类型 %T", wantErr, err)
		}
	})

	t.Run("非截止消息正常写入", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTable: map[PK]EventDB{
				PK(1): {
					MessageID: "1",
					Seq:       1,
					End:       false,
				},
			},
			eventGroupStateTable: map[PK]EventGroupStateDB{
				PK(1): {
					Amount: 1,
					State:  domain.StatePending,
					Retry:  0,
					End:    false,
					EndSeq: 0,
				},
			},
			eventTableNextPK:      2,
			eventStateTableNextPK: 2,
		}
		if err := memoryRepo.AddNewEvent(
			context.Background(),
			domain.Event{MessageID: "2", Seq: 2, End: false},
			mockTime,
		); err != nil {
			t.Fatalf("期望没有错误, 实际错误是%+v", err)
		}

		wantEventGroupState := EventGroupStateDB{
			Amount:   2,
			State:    domain.StatePending,
			Retry:    0,
			End:      false,
			EndSeq:   0,
			UpdateAt: mockTime.Now(),
		}
		actually := memoryRepo.eventGroupStateTable[PK(1)]
		if !reflect.DeepEqual(wantEventGroupState, actually) {
			t.Fatalf("期望%+v, 实际%+v", wantEventGroupState, actually)
		}
	})

	test = []struct {
		name                string
		memoryRepo          MemoryRepo
		canGetNow           domain.CanGetNow
		event               domain.Event
		wantEventGroupState EventGroupStateDB
	}{
		{
			name: "截止消息正常写入",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {MessageID: "1", Seq: 1, End: false},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						Amount: 1,
						State:  domain.StatePending,
						Retry:  0,
						End:    false,
						EndSeq: 0,
					},
				},
				eventTableNextPK:      2,
				eventStateTableNextPK: 2,
			},
			canGetNow: mockTime,
			event:     domain.Event{MessageID: "2", Seq: 2, End: true},
			wantEventGroupState: EventGroupStateDB{
				Amount:   2,
				State:    domain.StatePending,
				Retry:    0,
				End:      true,
				EndSeq:   2,
				UpdateAt: mockTime.Now(),
			},
		},
		{
			name: "截止消息正常写入，并清理Seq比截止还大的消息",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {MessageID: "1", Seq: 1, End: false},
					PK(2): {MessageID: "2", Seq: 3, End: false},
					PK(3): {MessageID: "3", Seq: 4, End: false},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						Amount: 3,
						State:  domain.StatePending,
						Retry:  0,
						End:    false,
						EndSeq: 0,
					},
				},
				eventTableNextPK:      4,
				eventStateTableNextPK: 2,
			},
			canGetNow: mockTime,
			event:     domain.Event{MessageID: "4", Seq: 2, End: true},
			wantEventGroupState: EventGroupStateDB{
				Amount:   2,
				State:    domain.StatePending,
				Retry:    0,
				End:      true,
				EndSeq:   2,
				UpdateAt: mockTime.Now(),
			},
		},
	}

	for _, tt := range test {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.memoryRepo.AddNewEvent(
				context.Background(),
				tt.event,
				tt.canGetNow,
			); err != nil {
				t.Fatalf("期望没有错误, 实际错误是%+v", err)
			}

			actually := tt.memoryRepo.eventGroupStateTable[PK(1)]
			if !reflect.DeepEqual(tt.wantEventGroupState, actually) {
				t.Fatalf("期望%+v, 实际%+v", tt.wantEventGroupState, actually)
			}
		})
	}

	test = []struct {
		name                string
		memoryRepo          MemoryRepo
		canGetNow           domain.CanGetNow
		event               domain.Event
		wantEventGroupState EventGroupStateDB
	}{
		{
			name: "不能重复写入截止事件（Seq更小）",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {MessageID: "1", Seq: 1, End: false},
					PK(2): {MessageID: "2", Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						Amount: 2,
						State:  domain.StatePending,
						Retry:  0,
						End:    true,
						EndSeq: 3,
					},
				},
				eventTableNextPK:      3,
				eventStateTableNextPK: 2,
			},
			canGetNow: mockTime,
			event:     domain.Event{MessageID: "3", Seq: 2, End: true},
			wantEventGroupState: EventGroupStateDB{
				Amount: 2,
				State:  domain.StatePending,
				Retry:  0,
				End:    true,
				EndSeq: 3,
			},
		},
		{
			name: "不能重复写入截止事件（Seq更大）",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {MessageID: "1", Seq: 1, End: false},
					PK(2): {MessageID: "2", Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						Amount: 2,
						State:  domain.StatePending,
						Retry:  0,
						End:    true,
						EndSeq: 3,
					},
				},
				eventTableNextPK:      3,
				eventStateTableNextPK: 2,
			},
			canGetNow: mockTime,
			event:     domain.Event{MessageID: "3", Seq: 4, End: true},
			wantEventGroupState: EventGroupStateDB{
				Amount: 2,
				State:  domain.StatePending,
				Retry:  0,
				End:    true,
				EndSeq: 3,
			},
		},
	}

	for _, tt := range test {
		t.Run(tt.name, func(t *testing.T) {
			wantErr := DuplicateEndEventError{}

			if err := tt.memoryRepo.AddNewEvent(
				context.Background(),
				tt.event,
				tt.canGetNow,
			); reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
				t.Fatalf("期望错误是%T, 实际错误是%T", wantErr, err)
			}

			actually := tt.memoryRepo.eventGroupStateTable[PK(1)]
			if !reflect.DeepEqual(tt.wantEventGroupState, actually) {
				t.Fatalf("期望%+v, 实际%+v", tt.wantEventGroupState, actually)
			}
		})
	}

	t.Run("组截止后不接受Seq比EndSeq还大的事件", func(t *testing.T) {
		wantErr := EventSeqOverflowError{}
		eventGroupStateDB := EventGroupStateDB{
			Amount: 2,
			State:  domain.StatePending,
			Retry:  0,
			End:    true,
			EndSeq: 3,
		}

		memoryRepo := MemoryRepo{
			eventTable: map[PK]EventDB{
				PK(1): {MessageID: "1", Seq: 1, End: false},
				PK(2): {MessageID: "2", Seq: 3, End: true},
			},
			eventGroupStateTable: map[PK]EventGroupStateDB{
				PK(1): eventGroupStateDB,
			},
			eventTableNextPK:      3,
			eventStateTableNextPK: 2,
		}
		event := domain.Event{MessageID: "3", Seq: 4, End: false}

		if err := memoryRepo.AddNewEvent(
			context.Background(),
			event,
			mockTime,
		); reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
			t.Fatalf("期望错误是%T, 实际错误是%T", wantErr, err)
		}

		actually := memoryRepo.eventGroupStateTable[PK(1)]
		if !reflect.DeepEqual(eventGroupStateDB, actually) {
			t.Fatalf("期望%+v, 实际%+v", eventGroupStateDB, actually)
		}
	})

	t.Run("组截止后接受Seq比EndSeq小的事件", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTable: map[PK]EventDB{
				PK(1): {MessageID: "1", Seq: 1, End: false},
				PK(2): {MessageID: "2", Seq: 3, End: true},
			},
			eventGroupStateTable: map[PK]EventGroupStateDB{
				PK(1): {
					Amount: 2,
					State:  domain.StatePending,
					Retry:  0,
					End:    true,
					EndSeq: 3,
				},
			},
			eventTableNextPK:      3,
			eventStateTableNextPK: 2,
		}
		event := domain.Event{MessageID: "3", Seq: 2, End: false}

		tmpMockTime := MockTime{mockTime.now.Add(time.Second)}

		if err := memoryRepo.AddNewEvent(
			context.Background(),
			event,
			tmpMockTime,
		); err != nil {
			t.Fatalf("期望没有错误, 实际错误是%+v", err)
		}

		wantEventGroupState := EventGroupStateDB{
			Amount:   3,
			State:    domain.StatePending,
			Retry:    0,
			End:      true,
			EndSeq:   3,
			UpdateAt: tmpMockTime.now,
		}
		actually := memoryRepo.eventGroupStateTable[PK(1)]
		if !reflect.DeepEqual(wantEventGroupState, actually) {
			t.Fatalf("期望%+v, 实际%+v", wantEventGroupState, actually)
		}
	})

	tmpMockTime := MockTime{mockTime.now.Add(time.Second)}
	test = []struct {
		name                string
		memoryRepo          MemoryRepo
		canGetNow           domain.CanGetNow
		event               domain.Event
		wantEventGroupState EventGroupStateDB
	}{
		{
			name: "新的事件组（未截止）",
			memoryRepo: MemoryRepo{
				eventTable:            map[PK]EventDB{},
				eventGroupStateTable:  map[PK]EventGroupStateDB{},
				eventTableNextPK:      1,
				eventStateTableNextPK: 1,
			},
			canGetNow: tmpMockTime,
			event:     domain.Event{MessageID: "1", Seq: 1, End: false},
			wantEventGroupState: EventGroupStateDB{
				Amount:   1,
				State:    domain.StatePending,
				Retry:    0,
				End:      false,
				EndSeq:   0,
				UpdateAt: tmpMockTime.now,
			},
		},
		{
			name: "新的事件组（已截止）",
			memoryRepo: MemoryRepo{
				eventTable:            map[PK]EventDB{},
				eventGroupStateTable:  map[PK]EventGroupStateDB{},
				eventTableNextPK:      1,
				eventStateTableNextPK: 1,
			},
			canGetNow: tmpMockTime,
			event:     domain.Event{MessageID: "1", Seq: 1, End: true},
			wantEventGroupState: EventGroupStateDB{
				Amount:   1,
				State:    domain.StatePending,
				Retry:    0,
				End:      true,
				EndSeq:   1,
				UpdateAt: tmpMockTime.now,
			},
		},
	}
	for _, tt := range test {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.memoryRepo.AddNewEvent(
				context.Background(),
				tt.event,
				tt.canGetNow,
			); err != nil {
				t.Fatalf("期望没有错误, 实际错误是%+v", err)
			}

			actually := tt.memoryRepo.eventGroupStateTable[PK(1)]
			if !reflect.DeepEqual(tt.wantEventGroupState, actually) {
				t.Fatalf("期望%+v, 实际%+v", tt.wantEventGroupState, actually)
			}
		})
	}
}
