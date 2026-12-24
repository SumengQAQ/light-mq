package repository

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain"
)

// type RealTime struct{}
//
// func (r RealTime) Now() time.Time {
// 	return time.Now()
// }
//
// func (r RealTime) Sleep(d time.Duration) {
// 	time.Sleep(d)
// }

type MockTime struct {
	now time.Time
}

func (m *MockTime) Now() time.Time {
	return m.now
}

func (m *MockTime) Sleep(d time.Duration) {
	m.now = m.now.Add(d)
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
				State: domain.StatePending,
				Retry: 0,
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
		canGetNow           domain.Time
		event               domain.Event
		wantEventGroupState EventGroupStateDB
	}
	mockTime := &MockTime{now: time.Now()}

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

	t.Run("同事件组内偏移量冲突", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTable: map[PK]EventDB{
				PK(1): {MessageID: "1", Seq: 1},
			},
			eventTableNextPK: 2,
		}
		wantErr := UniqueKeyConflictError{}
		err := memoryRepo.AddNewEvent(context.Background(), domain.Event{MessageID: "2", Seq: 1}, mockTime)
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
		canGetNow           domain.Time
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
		canGetNow           domain.Time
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

		tmpMockTime := &MockTime{mockTime.now.Add(time.Second)}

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

	tmpMockTime := &MockTime{mockTime.now.Add(time.Second)}
	test = []struct {
		name                string
		memoryRepo          MemoryRepo
		canGetNow           domain.Time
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

func TestUpdateEventGroupState(t *testing.T) {
	mockTime := &MockTime{now: time.Now()}

	t.Run("未找到事件组", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTable:            map[PK]EventDB{},
			eventGroupStateTable:  map[PK]EventGroupStateDB{},
			eventTableNextPK:      1,
			eventStateTableNextPK: 1,
		}

		eventGroup := domain.EventGroup{
			Events: []domain.Event{{MessageID: "1", Seq: 1, End: true}},
			State:  domain.StatePending,
			Retry:  0,
		}

		wantErr := EventStateNotFoundError{}

		err := memoryRepo.UpdateEventGroupState(context.Background(), eventGroup, mockTime)
		if reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
			t.Fatalf("期望类型 %T, 实际类型 %T", wantErr, err)
		}
	})

	states := []domain.State{
		domain.StatePending,
		domain.StateProcessing,
		domain.StateSuccess,
		domain.StateFailed,
		domain.StateDead,
	}

	for _, state1 := range states {
		for _, state2 := range states {
			t.Run(fmt.Sprintf("%s -> %s", state1, state2), func(t *testing.T) {
				memoryRepo := MemoryRepo{
					eventTable: map[PK]EventDB{
						PK(1): {Seq: 1, End: true},
					},
					eventGroupStateTable: map[PK]EventGroupStateDB{
						PK(1): {
							Amount: 1,
							State:  state1,
							Retry:  0,
							End:    true,
							EndSeq: 1,
						},
					},
					eventTableNextPK:      2,
					eventStateTableNextPK: 2,
				}
				eventGroup := domain.EventGroup{
					Events: []domain.Event{{Seq: 1, End: true}},
					State:  state2,
					Retry:  0,
				}

				mockTime.Sleep(time.Second)

				wantEventGroupState := EventGroupStateDB{
					Amount:   1,
					State:    state2,
					Retry:    0,
					End:      true,
					EndSeq:   1,
					UpdateAt: mockTime.now,
				}

				if err := memoryRepo.UpdateEventGroupState(
					context.Background(),
					eventGroup,
					mockTime,
				); err != nil {
					t.Fatalf("期望没有错误, 实际错误是%+v", err)
				}

				actually := memoryRepo.eventGroupStateTable[PK(1)]

				if !reflect.DeepEqual(actually, wantEventGroupState) {
					t.Fatalf("期望%+v, 实际%+v", wantEventGroupState, actually)
				}
			})
		}
	}
}

// {EventGroupIdentifier:{QueueID:0 GroupName:} Amount:1 State:Pending Retry:0 End:true EndSeq:1 UpdateAt:2026-12-14 12:46:27.184582795 +0800 CST m=+1.005331535},
// {EventGroupIdentifier:{QueueID:0 GroupName:} Amount:1 State:Pending Retry:0 End:true EndSeq:0 UpdateAt:2026-12-14 12:46:27.184582795 +0800 CST m=+1.005331535}

func TestGetEventGroup(t *testing.T) {
	t.Run("事件组不存在", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTable:            map[PK]EventDB{},
			eventGroupStateTable:  map[PK]EventGroupStateDB{},
			eventTableNextPK:      1,
			eventStateTableNextPK: 1,
		}
		_, err := memoryRepo.GetEventGroup(context.Background(), domain.EventGroupIdentifier{})
		wantErr := EventStateNotFoundError{}
		if reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
			t.Fatalf("期望%T, 实际%T", wantErr, err)
		}
	})

	tests := []struct {
		name       string
		memoryRepo MemoryRepo
		want       domain.EventGroup
	}{
		{
			name: "完整组能读取",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {
						MessageID: "1",
						Seq:       1,
						End:       false,
					},
					PK(2): {
						MessageID: "2",
						Seq:       2,
						End:       true,
					},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						Amount: 2,
						State:  domain.StatePending,
						Retry:  0,
						End:    true,
						EndSeq: 2,
					},
				},
				eventTableNextPK:      3,
				eventStateTableNextPK: 2,
			},
			want: domain.EventGroup{
				Events: []domain.Event{
					{MessageID: "1", Seq: 1, End: false},
					{MessageID: "2", Seq: 2, End: true},
				},
				State: domain.StatePending,
				Retry: 0,
			},
		},
		{
			name: "未截止的能读取",
			memoryRepo: MemoryRepo{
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
			},
			want: domain.EventGroup{
				Events: []domain.Event{
					{MessageID: "1", Seq: 1, End: false},
				},
				State: domain.StatePending,
				Retry: 0,
			},
		},
		{
			name: "截止但未集齐",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {
						MessageID: "1",
						Seq:       2,
						End:       true,
					},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {
						Amount: 1,
						State:  domain.StatePending,
						Retry:  0,
						End:    true,
						EndSeq: 2,
					},
				},
				eventTableNextPK:      2,
				eventStateTableNextPK: 2,
			},
			want: domain.EventGroup{
				Events: []domain.Event{
					{MessageID: "1", Seq: 2, End: true},
				},
				State: domain.StatePending,
				Retry: 0,
			},
		},
		{
			name: "死信",
			memoryRepo: MemoryRepo{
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
						State:  domain.StateDead,
						Retry:  0,
						End:    false,
						EndSeq: 0,
					},
				},
				eventTableNextPK:      2,
				eventStateTableNextPK: 2,
			},
			want: domain.EventGroup{
				Events: []domain.Event{
					{MessageID: "1", Seq: 1, End: false},
				},
				State: domain.StateDead,
				Retry: 0,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.memoryRepo.GetEventGroup(
				context.Background(),
				domain.EventGroupIdentifier{},
			)
			if err != nil {
				t.Fatalf("期望没有错误, 实际错误是%+v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("期望%T, 实际%T", tt.want, got)
			}
		})
	}
}

func TestEnableEventTimer(t *testing.T) {
	mockTime := &MockTime{time.Now()}
	unreachedTimeout := time.Second

	test := []struct {
		name       string
		memoryRepo MemoryRepo
		leSeq      int
		want       map[PK]EventTimeoutDB
	}{
		{
			name: "事件组第一次记录到超时表中",
			memoryRepo: MemoryRepo{
				eventTimeoutTable:       make(map[PK]EventTimeoutDB),
				eventTimeoutTableNextPK: 1,
			},
			leSeq: 1,
			want: map[PK]EventTimeoutDB{
				PK(1): {
					EventGroupIdentifier: domain.EventGroupIdentifier{},
					Seq:                  1,
					Timeout:              config.Permanent,
				},
			},
		},
		{
			name: "Seq较大的到达，给Seq较小的开计时，不更新已经有的计时",
			memoryRepo: MemoryRepo{
				eventTimeoutTable: map[PK]EventTimeoutDB{
					PK(1): {
						EventGroupIdentifier: domain.EventGroupIdentifier{},
						Seq:                  2,
						Timeout:              config.Permanent,
					},
					PK(2): {
						EventGroupIdentifier: domain.EventGroupIdentifier{},
						Seq:                  5,
						Timeout:              config.Permanent,
					},
				},
				eventTimeoutTableNextPK: 3,
			},
			leSeq: 3,
			want: map[PK]EventTimeoutDB{
				PK(1): {
					EventGroupIdentifier: domain.EventGroupIdentifier{},
					Seq:                  2,
					Timeout:              config.Permanent,
				},
				PK(2): {
					EventGroupIdentifier: domain.EventGroupIdentifier{},
					Seq:                  5,
					Timeout:              config.Permanent,
				},
				PK(3): {
					EventGroupIdentifier: domain.EventGroupIdentifier{},
					Seq:                  1,
					Timeout:              mockTime.Now().Add(unreachedTimeout),
				},
				PK(4): {
					EventGroupIdentifier: domain.EventGroupIdentifier{},
					Seq:                  3,
					Timeout:              config.Permanent,
				},
			},
		},
	}

	equal := func(want, got EventTimeoutDB) bool {
		t.Helper()
		return want.EventGroupIdentifier == got.EventGroupIdentifier &&
			want.Seq == got.Seq &&
			want.Timeout.Equal(got.Timeout)
	}

	for _, tt := range test {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.memoryRepo.EnableEventTimer(
				context.Background(),
				domain.EventGroupIdentifier{},
				mockTime,
				tt.leSeq,
				unreachedTimeout,
			); err != nil {
				t.Fatalf("期望没有错误, 实际错误是%+v", err)
			}

			for i := range max(len(tt.want), len(tt.memoryRepo.eventTimeoutTable)) {
				pk := PK(i + 1)
				want, ok1 := tt.want[pk]
				got, ok2 := tt.memoryRepo.eventTimeoutTable[pk]
				if !ok1 || !ok2 || !equal(want, got) {
					t.Fatalf("期望%+v，实际%+v", tt.want, tt.memoryRepo.eventTimeoutTable)
				}
			}
		})
	}
}

func TestGetEventGroupsWhichUnreachedTimeout(t *testing.T) {
	mockTime := &MockTime{time.Now()}

	visible := mockTime.Now().Add(-time.Minute)
	invisible := mockTime.Now().Add(time.Minute)

	t.Run("超时表里面有，但是事件表里面没有", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTimeoutTable: map[PK]EventTimeoutDB{
				PK(1): {Seq: 1, Timeout: visible},
			},
			eventTimeoutTableNextPK: 2,
		}
		wantErr := EventStateNotFoundError{}
		if _, err := memoryRepo.GetEventGroupsWhichUnreachedTimeout(
			context.Background(),
			mockTime,
		); reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
			t.Fatalf("期望错误是%T, 实际错误是%T", wantErr, err)
		}
	})

	t.Run("已经集齐", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTable: map[PK]EventDB{
				PK(1): {Seq: 1},
				PK(2): {Seq: 2},
				PK(3): {Seq: 3, End: true},
			},
			eventGroupStateTable: map[PK]EventGroupStateDB{
				PK(1): {Amount: 1, End: true, EndSeq: 3},
			},
			eventTimeoutTable: map[PK]EventTimeoutDB{
				PK(1): {Seq: 1, Timeout: config.Permanent},
				PK(2): {Seq: 2, Timeout: config.Permanent},
				PK(3): {Seq: 3, Timeout: config.Permanent},
			},
			eventTableNextPK:        4,
			eventStateTableNextPK:   2,
			eventTimeoutTableNextPK: 4,
		}
		wantErr := NoEventGroupAvailableError{}
		if got, err := memoryRepo.GetEventGroupsWhichUnreachedTimeout(
			context.Background(),
			mockTime,
		); reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
			t.Fatalf("期望错误是%T, 实际错误是%T", wantErr, err)
		} else if len(got) > 0 {
			t.Fatalf("期望没有找到符合的事件组, 实际找到了%+v", got)
		}
	})

	t.Run("没有超时的", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTimeoutTable: map[PK]EventTimeoutDB{
				PK(1): {Seq: 1, Timeout: invisible},
			},
			eventTimeoutTableNextPK: 2,
		}
		wantErr := NoEventGroupAvailableError{}
		if got, err := memoryRepo.GetEventGroupsWhichUnreachedTimeout(
			context.Background(),
			mockTime,
		); reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
			t.Fatalf("期望错误是%T, 实际错误是%T", wantErr, err)
		} else if len(got) > 0 {
			t.Fatalf("期望没有找到符合的事件组, 实际找到了%+v", got)
		}
	})

	t.Run("有超时的", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTable: map[PK]EventDB{
				PK(1): {Seq: 2},
			},
			eventGroupStateTable: map[PK]EventGroupStateDB{
				PK(1): {Amount: 1},
			},
			eventTimeoutTable: map[PK]EventTimeoutDB{
				PK(1): {Seq: 1, Timeout: visible},
				PK(2): {Seq: 2, Timeout: config.Permanent},
			},
			eventTableNextPK:        2,
			eventStateTableNextPK:   2,
			eventTimeoutTableNextPK: 3,
		}
		want := []domain.EventGroup{
			{Events: []domain.Event{{Seq: 2}}},
		}
		got, err := memoryRepo.GetEventGroupsWhichUnreachedTimeout(
			context.Background(),
			mockTime,
		)
		if err != nil {
			t.Fatalf("期望没有错误, 实际错误是%+v", err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("期望%+v，实际%+v", want, got)
		}
	})
}

func TestGetEventGroupsWhichPendingTimeout(t *testing.T) {
	var test []struct {
		name       string
		memoryRepo MemoryRepo
	}

	mockTime := &MockTime{time.Now()}

	pendingTimeout := time.Minute
	overdue := mockTime.Now().Add(-pendingTimeout)
	notOverdue := mockTime.Now().Add(pendingTimeout)

	test = []struct {
		name       string
		memoryRepo MemoryRepo
	}{
		{
			name: "已经收集齐了，还没有被分发，但是已经超时了",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {Seq: 1},
					PK(2): {Seq: 2},
					PK(3): {Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {State: domain.StatePending, Amount: 3, End: true, EndSeq: 3, UpdateAt: overdue},
				},
			},
		},
		{
			name: "还没有超时",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {Seq: 1},
					PK(2): {Seq: 2},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {State: domain.StatePending, Amount: 2, UpdateAt: notOverdue},
				},
			},
		},
		{
			name: "状态不是 Pending，即使超时也不会被匹配到",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {Seq: 1},
					PK(2): {Seq: 2},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {State: domain.StateProcessing, Amount: 2, UpdateAt: overdue},
				},
			},
		},
	}

	for _, tt := range test {
		t.Run(tt.name, func(t *testing.T) {
			wantErr := NoEventGroupAvailableError{}
			if got, err := tt.memoryRepo.GetEventGroupsWhichPendingTimeout(
				context.Background(),
				mockTime,
				pendingTimeout,
			); reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
				t.Fatalf("期望错误是%T, 实际错误是%T", wantErr, err)
			} else if len(got) > 0 {
				t.Fatalf("期望没有找到符合的事件组, 实际找到了%+v", got)
			}
		})
	}

	test = []struct {
		name       string
		memoryRepo MemoryRepo
	}{
		{
			name: "截止了但是没收集齐",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {Seq: 1},
					PK(3): {Seq: 3, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {State: domain.StatePending, Amount: 2, End: true, EndSeq: 3, UpdateAt: overdue},
				},
			},
		},
		{
			name: "没截止已经超时",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {Seq: 1},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {State: domain.StatePending, Amount: 1, UpdateAt: overdue},
				},
			},
		},
	}

	for _, tt := range test {
		t.Run(tt.name, func(t *testing.T) {
			wantElem, _ := tt.memoryRepo.GetEventGroup(
				context.Background(),
				domain.EventGroupIdentifier{},
			)
			want := []domain.EventGroup{wantElem}

			if got, err := tt.memoryRepo.GetEventGroupsWhichPendingTimeout(
				context.Background(),
				mockTime,
				pendingTimeout,
			); err != nil {
				t.Fatalf("期望没有错误, 实际错误是%+v", err)
			} else if !reflect.DeepEqual(got, want) {
				t.Fatalf("期望%+v，实际%+v", want, got)
			}
		})
	}
}

func TestGetEventGroupsWhichProcessingTimeout(t *testing.T) {
	var test []struct {
		name       string
		memoryRepo MemoryRepo
	}
	mockTime := &MockTime{time.Now()}

	processingTimeout := time.Minute
	overdue := mockTime.Now().Add(-processingTimeout)
	notOverdue := mockTime.Now().Add(processingTimeout)

	test = []struct {
		name       string
		memoryRepo MemoryRepo
	}{
		{
			name: "不是Processing，超时了也匹配不到",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {Seq: 1},
					PK(2): {Seq: 2, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {State: domain.StatePending, Amount: 2, End: true, EndSeq: 2, UpdateAt: overdue},
				},
			},
		},
		{
			name: "是Processing，但是没超时",
			memoryRepo: MemoryRepo{
				eventTable: map[PK]EventDB{
					PK(1): {Seq: 1},
					PK(2): {Seq: 2, End: true},
				},
				eventGroupStateTable: map[PK]EventGroupStateDB{
					PK(1): {State: domain.StateProcessing, Amount: 2, End: true, EndSeq: 2, UpdateAt: notOverdue},
				},
			},
		},
	}

	for _, tt := range test {
		t.Run(tt.name, func(t *testing.T) {
			wantErr := NoEventGroupAvailableError{}
			if got, err := tt.memoryRepo.GetEventGroupsWhichProcessingTimeout(
				context.Background(),
				mockTime,
				processingTimeout,
			); reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
				t.Fatalf("期望错误是%T, 实际错误是%T", wantErr, err)
			} else if len(got) > 0 {
				t.Fatalf("期望没有找到符合的事件组, 实际找到了%+v", got)
			}
		})
	}
}

func TestCleanUpTimeoutTable(t *testing.T) {
	mockTime := &MockTime{time.Now()}
	timeout := time.Minute
	overdue := mockTime.Now().Add(-timeout)
	notOverdue := mockTime.Now().Add(timeout)

	t.Run("清理超时表", func(t *testing.T) {
		memoryRepo := MemoryRepo{
			eventTimeoutTable: map[PK]EventTimeoutDB{
				PK(1): {Seq: 1, Timeout: overdue},
				PK(2): {Seq: 2, Timeout: notOverdue},
				PK(3): {
					EventGroupIdentifier: domain.EventGroupIdentifier{QueueID: 1, GroupName: "1"},
					Seq:                  1,
					Timeout:              overdue,
				},
			},
		}

		if err := memoryRepo.CleanUpTimeoutTable(
			context.Background(),
			domain.EventGroupIdentifier{},
			-1,
		); err != nil {
			t.Fatalf("期望没有错误, 实际错误是%+v", err)
		}

		_, ok1 := memoryRepo.eventTimeoutTable[PK(1)]
		_, ok2 := memoryRepo.eventTimeoutTable[PK(2)]
		_, ok3 := memoryRepo.eventTimeoutTable[PK(3)]

		if !(!ok1 && !ok2 && ok3) {
			t.Fatalf("期望只剩下PK(3)，实际%+v", memoryRepo.eventTimeoutTable)
		}
	})
}
