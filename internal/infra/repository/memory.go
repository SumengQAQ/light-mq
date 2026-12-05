package repository

import (
	"context"
	"fmt"
	"sort"

	"github.com/SumengQAQ/light-mq/internal/domain"
)

type PK int

type MemoryRepo struct {
	// NOTE 现在就三个表足够了
	// eventTable的主键其实就是MessageID，但是这里为了统一就先用PK吧，效果是一样的
	// MessageID用雪花算法就行了……或者用号段模式也行，但是这块先用自增的来模拟一下
	eventTable      map[PK]EventDB
	eventStateTable map[PK]EventGroupStateDB
	abnormalTable   map[PK]AbnormalDB

	eventTableNextPK      PK
	eventStateTableNextPK PK
	abnormalTableNextPK   PK

	// eventTableLocked      map[PK]struct{}
	eventStateTableLocked map[PK]struct{}
	// abnormalTableLocked   map[PK]struct{}
}

var _ domain.Repository = (*MemoryRepo)(nil)

func NewMemoryRepo() *MemoryRepo {
	return &MemoryRepo{
		eventTable:            make(map[PK]EventDB),
		eventStateTable:       make(map[PK]EventGroupStateDB),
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

func (m *MemoryRepo) FindClaimableGroup(ctx context.Context, queueID domain.QueueID) (domain.EventGroup, error) {
	var pk PK

	for k, v := range m.eventStateTable {
		if v.QueueID != queueID {
			continue
		}
		if _, ok := m.eventStateTableLocked[k]; ok {
			continue
		}
		if m.isAbnormal(v.QueueID, v.GroupName) {
			continue
		}
		// 找到第一个状态为 Pending / Failed，拥有截止消息且 Amount == EndSeq 的消息组
		// 当然其实也是有 Amount > EndSeq 的情况的，这种情况就是肯定有重复的，上面的情况是可能有重复的
		// TODO 所以再来一个协程扫描 Amount > EndSeq 的，再直接写入异常表，Amount > EndSeq 的不会被其他协程扫到，不需要担心并发问题
		if (v.State == domain.StatePending || v.State == domain.StateFailed) && v.End && v.Amount == v.EndSeq {
			// WARN 此处并非真实情况，如果是真实情况的话，在上述的多协程下可能需要等锁，不可能直接就申请成功了，此处仅为单协程基础逻辑
			m.eventStateTableLocked[k] = struct{}{}
			pk = k
			break
		}
	}

	defer delete(m.eventStateTableLocked, pk)

	if pk == 0 {
		// 虽然暂时没有可以被读取的事件组不是异常情况，但是要让上面知道才行，否则一看返回nil还以为可以继续执行呢
		return domain.EventGroup{}, nil
	}

	// 没人能动别的属性，要变的话也只有 State 了
	eventStateDB := m.eventStateTable[pk]
	if !(eventStateDB.State == domain.StatePending || eventStateDB.State == domain.StateFailed) {
		return domain.EventGroup{}, DataChangedError{}
	}

	groupName := eventStateDB.GroupName

	eventDBs := make([]EventDB, 0, eventStateDB.Amount)
	for _, eventDB := range m.eventTable {
		if eventDB.QueueID == queueID && eventDB.GroupName == groupName {
			eventDBs = append(eventDBs, eventDB)
		}
	}
	sort.Slice(eventDBs, func(i, j int) bool { return eventDBs[i].Seq < eventDBs[j].Seq })

	// REVIEW Codex别写在这里啊，这个只是负责找出来，具体要不要放到异常表还要用应用服务编排呢……
	//  而且校验用的是 domain.EventGroup.IsValid，同一个功能不要有多个实现
	return assembleEventGroup(eventDBs, eventStateDB), nil
}

func (m *MemoryRepo) isAbnormal(queueID domain.QueueID, groupName domain.GroupName) bool {
	for _, abnormal := range m.abnormalTable {
		if abnormal.QueueID == queueID && abnormal.GroupName == groupName {
			return true
		}
	}
	return false
}

func (m *MemoryRepo) recordAbnormal(queueID domain.QueueID, groupName domain.GroupName) {
	if m.isAbnormal(queueID, groupName) {
		return
	}
	m.abnormalTable[m.abnormalTableNextPK] = AbnormalDB{QueueID: queueID, GroupName: groupName}
	m.abnormalTableNextPK++
}

// WARN 内存版本的很难表示锁，干脆先不写锁了，反正又不能起到等待的效果……

func (m *MemoryRepo) AddNewEvent(ctx context.Context, event domain.Event) error {
	// MessageID 是唯一键，写入不了的话，肯定等着Pending超时直接进死信（事实上也不一定，如果有两个一样的Seq，一个冲突了一个没冲突呢，这竟然能跑……）
	for _, eventDB := range m.eventTable {
		if eventDB.MessageID == event.MessageID {
			return UniqueKeyConflictError{
				Table: "event",
				UK:    fmt.Sprintf("message_id: %s", eventDB.MessageID),
			}
		}
	}

	var originalState *EventGroupStateDB
	originalPK := PK(0)
	for pk, x := range m.eventStateTable {
		if x.QueueID == event.QueueID && x.GroupName == event.GroupName {
			originalState = new(x)
			originalPK = pk
		}
	}

	if originalState != nil {
		if originalState.End == true {
			if event.End == true {
				return DuplicateEndEventError{
					UK: fmt.Sprintf("queue_id: %d, group_name: %s", originalState.QueueID, originalState.GroupName),
				}
			}
			if event.Seq >= originalState.EndSeq {
				return EventSeqOverflowError{
					UK:     fmt.Sprintf("queue_id: %d, group_name: %s", originalState.QueueID, originalState.GroupName),
					EndSeq: originalState.EndSeq,
					NewSeq: event.Seq,
				}
			}

			m.eventTable[m.eventTableNextPK] = fromEventToEventDB(event)
			m.eventTableNextPK++

			tmp := m.eventStateTable[originalPK]
			tmp.Amount += 1
			m.eventStateTable[originalPK] = tmp

			return nil
		}

		m.eventTable[m.eventTableNextPK] = fromEventToEventDB(event)
		m.eventTableNextPK++

		tmp := m.eventStateTable[originalPK]
		tmp.Amount += 1

		if event.End == true {
			tmp.End = true
			tmp.EndSeq = event.Seq

			// NOTE 移除比截止事件Seq还大的全部事件
			// 为什么不取等于，因为这Seq重复了就是生产者没想好，等着被读取到之后 CheckEventGroupIsValid 直接进入异常表
			var pks []PK
			for pk, eventDB := range m.eventTable {
				if eventDB.QueueID == event.QueueID && eventDB.GroupName == event.GroupName && eventDB.Seq > tmp.EndSeq {
					pks = append(pks, pk)
				}
			}
			for _, pk := range pks {
				delete(m.eventTable, pk)
			}

			tmp.Amount -= len(pks)
		}

		m.eventStateTable[originalPK] = tmp

		return nil
	}

	m.eventTable[m.eventTableNextPK] = fromEventToEventDB(event)
	m.eventTableNextPK++

	var endSeq int
	if event.End == true {
		endSeq = 1
	} else {
		endSeq = 0
	}

	m.eventStateTable[m.eventStateTableNextPK] = EventGroupStateDB{
		QueueID:   event.QueueID,
		GroupName: event.GroupName,
		Amount:    1,
		State:     domain.StatePending,
		Retry:     0,
		End:       event.End,
		EndSeq:    endSeq,
	}
	m.eventStateTableNextPK++

	return nil
}

func (m *MemoryRepo) UpdateEventGroupState(ctx context.Context, eventGroup domain.EventGroup) error {
	// FACT 能走到这里的都经过 domain.EventGroup.ApplyResult 了，而且是拿着锁的，所以理论上没问题，这个 error 对应的只是 ctx
	originalPK := PK(0)
	for pk, x := range m.eventStateTable {
		if x.QueueID == eventGroup.QueueID && x.GroupName == eventGroup.GroupName {
			originalPK = pk
		}
	}
	if originalPK == 0 {
		return EventStateNotFoundError{
			UK: fmt.Sprintf("queue_id: %d, group_name: %s", eventGroup.QueueID, eventGroup.GroupName),
		}
	}
	_, eventGroupStateDB := deconstructEventGroup(eventGroup)
	m.eventStateTable[originalPK] = eventGroupStateDB
	return nil
}

func (m *MemoryRepo) GetEventGroup(ctx context.Context, queueID domain.QueueID, groupName domain.GroupName) (domain.EventGroup, error) {
	var eventGroupStateDB *EventGroupStateDB
	for _, state := range m.eventStateTable {
		if state.QueueID == queueID && state.GroupName == groupName {
			stateCopy := state
			eventGroupStateDB = &stateCopy
			break
		}
	}
	if eventGroupStateDB == nil {
		return domain.EventGroup{}, EventStateNotFoundError{
			UK: fmt.Sprintf("queue_id: %d, group_name: %s", queueID, groupName),
		}
	}

	eventDBs := make([]EventDB, 0, eventGroupStateDB.Amount)
	for _, eventDB := range m.eventTable {
		if eventDB.QueueID == queueID && eventDB.GroupName == groupName {
			eventDBs = append(eventDBs, eventDB)
		}
	}
	sort.Slice(eventDBs, func(i, j int) bool { return eventDBs[i].Seq < eventDBs[j].Seq })
	return assembleEventGroup(eventDBs, *eventGroupStateDB), nil
}
