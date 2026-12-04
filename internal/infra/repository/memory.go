package repository

import (
	"context"
	"errors"

	"github.com/SumengQAQ/light-mq/internal/domain"
)

type PK int

type MemoryRepo struct {
	// NOTE 现在就三个表足够了
	// eventTable的主键其实就是MessageID，但是这里为了统一就先用PK吧，效果是一样的
	// MessageID用雪花算法就行了……或者用号段模式也行，但是这块先用自增的来模拟一下
	eventTable      map[PK]EventDB
	eventStateTable map[PK]EventStateDB
	abnormalTable   map[PK]AbnormalDB

	eventTableNextPK      int
	eventStateTableNextPK int
	abnormalTableNextPK   int

	// eventTableLocked      map[PK]struct{}
	eventStateTableLocked map[PK]struct{}
	// abnormalTableLocked   map[PK]struct{}
}

func NewMemoryRepo() *MemoryRepo {
	return &MemoryRepo{
		eventTable:            make(map[PK]EventDB),
		eventStateTable:       make(map[PK]EventStateDB),
		abnormalTable:         make(map[PK]AbnormalDB),
		eventTableNextPK:      1,
		eventStateTableNextPK: 1,
		abnormalTableNextPK:   1,
		// eventTableLocked:      make(map[PK]struct{}),
		eventStateTableLocked: make(map[PK]struct{}),
		// abnormalTableLocked:   make(map[PK]struct{}),
	}
}

// WARN 假设有多个协程读取，会出现两个协程都找到同一个符合条件的事件组，然后分别去申请排他锁的情况
// 此时后申请的必定会被第一个协程阻塞，直到第一个协程处理完毕并释放排他锁
// 申请到之后检查状态已经变为 Processing，或者是处理过快导致已经变为 Success / Failed / Dead
// 读到数据后检查，如果此时状态不是 Pending / Failed（实际上不可能是Pending），就会放弃本次读取
// 所以性能会暴跌，但是目前是单协程，因此不会遇到这种情况
// 解决方法为直接第一次检索的时申请排他锁即可（加锁顺序应该是相同的，不会有死锁问题），代价是锁范围扩大

var DataChangedError = errors.New("data has been changed, please try again")

func (m MemoryRepo) FindClaimableGroup(ctx context.Context, queueID domain.QueueID) ([]domain.Event, error) {
	var pk PK

	for k, v := range m.eventStateTable {
		if _, ok := m.eventStateTableLocked[k]; ok {
			continue
		}
		// 找到第一个状态为 Pending / Failed，拥有截止消息且 Amount == EndSeq 的消息组
		if (v.State == domain.StatePending || v.State == domain.StateFailed) && v.End && v.Amount == v.EndSeq {
			// WARN 此处并非真实情况，如果是真实情况的话，在上述的多协程下可能需要等锁，不可能直接就申请成功了，此处仅为单协程基础逻辑
			m.eventStateTableLocked[k] = struct{}{}
			pk = k
			break
		}
	}

	if pk == 0 {
		return nil, nil
	}

	// 没人能动别的属性，要变的话也只有 State 了
	eventStateDB := m.eventStateTable[pk]
	if !(eventStateDB.State == domain.StatePending || eventStateDB.State == domain.StateFailed) {
		return nil, DataChangedError
	}

	groupName := eventStateDB.GroupName

	eventGroup := make([]domain.Event, eventStateDB.Amount)
	i := 0
	for _, eventDB := range m.eventTable {
		if eventDB.QueueID == queueID && eventDB.GroupName == groupName {
			eventGroup[i] = fromDBToEvent(eventDB, eventStateDB)
			i += 1
		}
	}
	return eventGroup, nil
}

func (m MemoryRepo) AddNewEvent(ctx context.Context, event domain.Event) error {
	// TODO implement me
	panic("implement me")
}

func (m MemoryRepo) UpdateEventGroup(ctx context.Context, result domain.Result) error {
	// TODO implement me
	panic("implement me")
}
