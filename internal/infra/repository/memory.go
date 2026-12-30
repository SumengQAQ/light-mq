package repository

import (
	"context"
	"database/sql"
	"slices"
	"sort"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

type PK int

type MemoryRepo struct {
	// NOTE 现在就三个表足够了
	// eventTable的主键其实就是MessageID，但是这里为了统一就先用PK吧，效果是一样的
	// MessageID用雪花算法就行了……或者用号段模式也行，但是这块先用自增的来模拟一下
	eventTable           map[PK]EventDB
	eventGroupStateTable map[PK]EventGroupStateDB
	eventTimeoutTable    map[PK]EventTimeoutDB

	eventTableNextPK        PK
	eventStateTableNextPK   PK
	eventTimeoutTableNextPK PK

	// WARN 这个东西目前挺没用的，这个东西如果真的要实现等待的效果的话，也是类似于表锁的效果，不能像真的意义给某些行加锁
	// 所以在大部分的方法和测试中并没有涉及 eventStateTableLocked 这个属性，因此也不会去验证 DataChangedError 这条路径
	// 内存不实现不代表真实数据库不实现
	// eventStateTableLocked map[PK]struct{}
	// eventTimeoutTableLocked map[PK]struct{}
}

var _ port.Repository = (*MemoryRepo)(nil)

func NewMemoryRepo() *MemoryRepo {
	return &MemoryRepo{
		eventTable:              make(map[PK]EventDB),
		eventGroupStateTable:    make(map[PK]EventGroupStateDB),
		eventTimeoutTable:       make(map[PK]EventTimeoutDB),
		eventTableNextPK:        1,
		eventStateTableNextPK:   1,
		eventTimeoutTableNextPK: 1,
	}
}

func sameEventGroup(
	queueID types.QueueID,
	groupName types.GroupName,
	id event_group_id.EventGroupID,
) bool {
	return queueID == id.QueueID && groupName == id.GroupName
}

// WARN 假设有多个协程读取，会出现两个协程都找到同一个符合条件的事件组，然后分别去申请排他锁的情况
// 此时后申请的必定会被第一个协程阻塞，直到第一个协程处理完毕并释放排他锁
// 申请到之后检查状态已经变为 Processing，或者是处理过快导致已经变为 Success / Failed / Dead
// 读到数据后检查，如果此时状态不是 Pending / Failed（实际上不可能是Pending），就会放弃本次读取
// 所以性能会暴跌，但是目前是单协程，因此不会遇到这种情况
// 解决方法为直接第一次检索的时申请排他锁即可（加锁顺序应该是相同的，不会有死锁问题），代价是锁范围扩大

// REVIEW 就是伪命题，因为这种读-上锁-检查的在单协程里面没有人和你抢，是没必要的
// 但是多个协程的话就会遇到上面的问题，所以必须检索的同时加排他锁
// 对于内存资源库的实现不变，变的只是应用服务层

func (m *MemoryRepo) FindClaimableGroup(ctx context.Context, queueID types.QueueID) ([]event_group.EventGroup, error) {
	const Op = "FindClaimableGroup"
	var pks []PK

	for k, v := range m.eventGroupStateTable {
		if v.QueueID != queueID {
			continue
		}
		// 找到第一个状态为 Pending / Failed，拥有截止消息且 Amount == EndSeq 的消息组。
		if (v.State == state.Pending || v.State == state.Failed) && v.End && v.Amount == v.EndSeq {
			// WARN 此处并非真实情况，如果是真实情况的话，在上述的多协程下可能需要等锁，不可能直接就申请成功了，此处仅为单协程基础逻辑
			// m.eventStateTableLocked[k] = struct{}{}
			pks = append(pks, k)
			break
		}
	}

	// defer delete(m.eventStateTableLocked, pk)

	// 之前就把 NoEventGroupAvailableError 写了，但是没用上，现在用上了
	// 虽然没找到事件并不算异常情况，但是还是要和正常找到区分开才行
	if len(pks) == 0 {
		// 虽然暂时没有可以被读取的事件组不是异常情况，但是要让上面知道才行，否则一看返回nil还以为可以继续执行呢
		return nil, fault.OpError{
			Op:    Op,
			Err:   ErrUnavailable,
			Retry: config.RetryAllowed,
		}
	}

	eventGroups := make([]event_group.EventGroup, 0, len(pks))

	for _, pk := range pks {
		eventStateDB := m.eventGroupStateTable[pk]

		eventDBs := make([]EventDB, 0, eventStateDB.Amount)
		for _, eventDB := range m.eventTable {
			if eventDB.QueueID == eventStateDB.QueueID &&
				eventDB.GroupName == eventStateDB.GroupName {
				eventDBs = append(eventDBs, eventDB)
			}
		}
		sort.Slice(eventDBs, func(i, j int) bool { return eventDBs[i].Seq < eventDBs[j].Seq })
		eventGroups = append(eventGroups, assembleEventGroup(eventDBs, eventStateDB))
	}

	return eventGroups, nil
}

// WARN 内存版本的很难表示锁，干脆先不写锁了，反正又不能起到等待的效果……

func (m *MemoryRepo) AddNewEvent(
	ctx context.Context,
	event event.Event,
	timeAbstract port.Time,
) error {
	const Op = "AddNewEvent"
	// EventID 是唯一键，写入不了的话，肯定等着Pending超时直接进死信
	for _, eventDB := range m.eventTable {
		if eventDB.EventID == event.EventID {
			return fault.OpError{
				Op:    Op,
				Err:   ErrConflict,
				Retry: config.RetryForbidden,
			}
		}
		if sameEventGroup(eventDB.QueueID, eventDB.GroupName, event.EventGroupID) &&
			eventDB.Seq == event.Seq {
			if slices.Equal(eventDB.Payload, event.Payload) && eventDB.End == event.End {
				return fault.OpError{
					Op:    Op,
					Err:   ErrAlreadyExists,
					Retry: config.RetryForbidden,
				}
			}
			return fault.OpError{
				Op:    Op,
				Err:   ErrConflict,
				Retry: config.RetryForbidden,
			}
		}
	}

	var originalState *EventGroupStateDB
	originalPK := PK(0)
	for pk, x := range m.eventGroupStateTable {
		if sameEventGroup(x.QueueID, x.GroupName, event.EventGroupID) {
			originalState = new(x)
			originalPK = pk
		}
	}

	if originalState != nil {
		if originalState.End == true {
			// DuplicateEndEventError 与 EventSeqOverflowError 的范围有重合的地方
			// 但是认为 DuplicateEndEventError 更强
			// 考虑过使用 error.Join，但是这样的话函数可能会返回单个异常（UniqueKeyConflictError）也可能会返回多个异常，会增加调用的难度

			if event.End == true {
				return fault.OpError{
					Op:    Op,
					Err:   event_group.ErrDuplicateEndEvent,
					Retry: config.RetryForbidden,
				}
			}
			if event.Seq > originalState.EndSeq {
				return fault.OpError{
					Op:    Op,
					Err:   event_group.ErrEventSeqExceedsEnd,
					Retry: config.RetryForbidden,
				}
			}

			m.eventTable[m.eventTableNextPK] = fromEventToEventDB(event)
			m.eventTableNextPK++

			tmp := m.eventGroupStateTable[originalPK]
			tmp.Amount += 1
			tmp.UpdateAt = timeAbstract.Now()
			m.eventGroupStateTable[originalPK] = tmp

			return nil
		}

		tmp := m.eventGroupStateTable[originalPK]
		tmp.Amount += 1
		tmp.UpdateAt = timeAbstract.Now()

		if event.End == true {
			// NOTE 移除大于截止事件 Seq 的全部事件（相同序号已被唯一键挡住）
			var pks []PK
			for pk, eventDB := range m.eventTable {
				if sameEventGroup(eventDB.QueueID, eventDB.GroupName, event.EventGroupID) &&
					eventDB.Seq > event.Seq {
					pks = append(pks, pk)
				}
			}
			for _, pk := range pks {
				delete(m.eventTable, pk)
			}

			tmp.End = true
			tmp.EndSeq = event.Seq
			tmp.Amount -= len(pks)
		}

		m.eventTable[m.eventTableNextPK] = fromEventToEventDB(event)
		m.eventTableNextPK++

		m.eventGroupStateTable[originalPK] = tmp

		return nil
	}

	m.eventTable[m.eventTableNextPK] = fromEventToEventDB(event)
	m.eventTableNextPK++

	var endSeq int
	if event.End == true {
		endSeq = event.Seq
	} else {
		endSeq = 0
	}

	m.eventGroupStateTable[m.eventStateTableNextPK] = EventGroupStateDB{
		QueueID:   event.QueueID,
		GroupName: event.GroupName,
		Amount:    1,
		State:     state.Pending,
		Retry:     0,
		End:       event.End,
		EndSeq:    endSeq,
		UpdateAt:  timeAbstract.Now(),
	}
	m.eventStateTableNextPK++

	return nil
}

// UpdateEventGroupState 如果是终态，顺便清理超时表，由应用服务层调用 CleanUpTimeoutTable
func (m *MemoryRepo) UpdateEventGroupState(
	ctx context.Context,
	eventGroup event_group.EventGroup,
	timeAbstract port.Time,
) error {
	const Op = "UpdateEventGroupState"
	// FACT 能走到这里的都经过 domain.EventGroup.ApplyResult 了，而且是拿着锁的，所以理论上没问题，这个 error 对应的只是 ctx
	// 而且不会去检查事件组内事件和数据库是否一致，因为走到这里的事件组都是已经集齐的了，事件组内事件不会有任何更改
	// 因为并没有检查事件表，所以其实事件表内没有这一组事件，状态也是可以更新成功的，但是这种情况并不会发生（不过在测试中有所体现）
	// 除了 domain.EventGroup.ApplyResult 外，还可能是从 MarkProcessing/Dead 来的
	originalPK := PK(0)
	for pk, x := range m.eventGroupStateTable {
		if sameEventGroup(x.QueueID, x.GroupName, eventGroup.EventGroupID) {
			originalPK = pk
		}
	}
	if originalPK == 0 {
		return fault.OpError{
			Op:    Op,
			Err:   ErrNotFound,
			Retry: config.RetryForbidden,
		}
	}
	_, eventGroupStateDB := deconstructEventGroup(eventGroup)
	eventGroupStateDB.UpdateAt = timeAbstract.Now()
	m.eventGroupStateTable[originalPK] = eventGroupStateDB
	return nil
}

func (m *MemoryRepo) GetEventGroup(
	ctx context.Context,
	eventGroupID event_group_id.EventGroupID,
) (event_group.EventGroup, error) {
	const Op = "GetEventGroup"
	var eventGroupStateDB *EventGroupStateDB
	for _, stateDB := range m.eventGroupStateTable {
		if sameEventGroup(stateDB.QueueID, stateDB.GroupName, eventGroupID) {
			eventGroupStateDB = new(stateDB)
			break
		}
	}
	if eventGroupStateDB == nil {
		return event_group.EventGroup{}, fault.OpError{
			Op:    Op,
			Err:   ErrNotFound,
			Retry: config.RetryForbidden,
		}
	}

	eventDBs := make([]EventDB, 0, eventGroupStateDB.Amount)
	for _, eventDB := range m.eventTable {
		if sameEventGroup(eventDB.QueueID, eventDB.GroupName, eventGroupID) {
			eventDBs = append(eventDBs, eventDB)
		}
	}
	sort.Slice(eventDBs, func(i, j int) bool { return eventDBs[i].Seq < eventDBs[j].Seq })
	return assembleEventGroup(eventDBs, *eventGroupStateDB), nil
}

// GetEventGroupWithoutTerminal 给处理返回结果时用的
// 如果因为意外出现了想要对终态再次处理返回结果的情况，不需要读出来之后再让聚合根拒绝状态转移了，直接不读终态即可
func (m *MemoryRepo) GetEventGroupWithoutTerminal(
	ctx context.Context,
	identifier event_group_id.EventGroupID,
) (event_group.EventGroup, error) {
	const Op = "GetEventGroupWithoutTerminal"
	var eventGroupStateDB *EventGroupStateDB
	for _, stateDB := range m.eventGroupStateTable {
		if sameEventGroup(stateDB.QueueID, stateDB.GroupName, identifier) &&
			!stateDB.State.IsTerminal() {
			eventGroupStateDB = new(stateDB)
			break
		}
	}
	if eventGroupStateDB == nil {
		return event_group.EventGroup{}, fault.OpError{
			Op:    Op,
			Err:   ErrNotFound,
			Retry: config.RetryForbidden,
		}
	}

	eventDBs := make([]EventDB, 0, eventGroupStateDB.Amount)
	for _, eventDB := range m.eventTable {
		if sameEventGroup(eventDB.QueueID, eventDB.GroupName, identifier) {
			eventDBs = append(eventDBs, eventDB)
		}
	}
	sort.Slice(eventDBs, func(i, j int) bool { return eventDBs[i].Seq < eventDBs[j].Seq })
	return assembleEventGroup(eventDBs, *eventGroupStateDB), nil
}

// EnableEventTimer 接在 AddNewEvent 后面
func (m *MemoryRepo) EnableEventTimer(
	ctx context.Context,
	identifier event_group_id.EventGroupID,
	timeAbstract port.Time,
	leSeq int,
	unreachedTimeout time.Duration,
) error {
	now := timeAbstract.Now()

	alreadyTimer := map[int]PK{}
	for pk, eventTimeoutDB := range m.eventTimeoutTable {
		if sameEventGroup(eventTimeoutDB.QueueID, eventTimeoutDB.GroupName, identifier) {
			alreadyTimer[eventTimeoutDB.Seq] = pk
		}
	}

	for seq := 1; seq < leSeq; seq++ {
		if _, ok := alreadyTimer[seq]; ok {
			continue
		}
		m.eventTimeoutTable[m.eventTimeoutTableNextPK] = EventTimeoutDB{
			QueueID:   identifier.QueueID,
			GroupName: identifier.GroupName,
			Seq:       seq,
			Timeout:   now.Add(unreachedTimeout),
		}
		m.eventTimeoutTableNextPK++
	}

	if pk, ok := alreadyTimer[leSeq]; ok {
		tmp := m.eventTimeoutTable[pk]
		tmp.Timeout = config.Permanent
		m.eventTimeoutTable[pk] = tmp
	} else {
		m.eventTimeoutTable[m.eventTimeoutTableNextPK] = EventTimeoutDB{
			QueueID:   identifier.QueueID,
			GroupName: identifier.GroupName,
			Seq:       leSeq,
			Timeout:   config.Permanent,
		}
		m.eventTimeoutTableNextPK++
	}

	return nil
}

func (m *MemoryRepo) GetEventGroupsWhichUnreachedTimeout(
	ctx context.Context,
	timeAbstract port.Time,
) ([]event_group.EventGroup, error) {
	const Op = "GetEventGroupsWhichUnreachedTimeout"
	// 可以直接检索的时候申请 EventGroupStateDB 的排他锁一步到位吗？
	// 好像也不是不行，但是SQL一定会很难写……
	identifierWithTimeout := make(map[event_group_id.EventGroupID]struct{})
	now := timeAbstract.Now()
	for _, eventTimeoutDB := range m.eventTimeoutTable {
		if eventTimeoutDB.Timeout != config.Permanent && eventTimeoutDB.Timeout.Before(now) {
			identifierWithTimeout[event_group_id.EventGroupID{
				QueueID:   eventTimeoutDB.QueueID,
				GroupName: eventTimeoutDB.GroupName,
			}] = struct{}{}
		}
	}

	eventGroups := make([]event_group.EventGroup, 0, len(identifierWithTimeout))
	for eachIdentifier := range identifierWithTimeout {
		// WARN 内存实现经过简化了，实际这里占排他锁的时候，where条件必须写未集齐的事件组！不然可能会等 FindClaimableGroup 的排他锁
		// GetEventGroup 内，已经拿到了 EventGroupStateDB 的排他锁
		// 那我直接在where里面就把条件匹配做完了，就能省掉 TimeoutBecauseUnreachedEvent 检查了，直接走 MarkDead 即可

		// 聚合根直接进行操作，如果条件不符合则原封不动不需要写回。所以更新时无需条件更新
		if eventGroup, err := m.GetEventGroup(ctx, eachIdentifier); err != nil {
			return nil, err
		} else {
			eventGroups = append(eventGroups, eventGroup)
		}
	}

	if len(eventGroups) == 0 {
		return nil, fault.OpError{
			Op:    Op,
			Err:   ErrUnavailable,
			Retry: config.RetryAllowed,
		}
	}

	// 直接跟上 UnreachedTimeout + UpdateEventGroupState
	return eventGroups, nil
}

func (m *MemoryRepo) GetEventGroupsWhichPendingTimeout(
	ctx context.Context,
	timeAbstract port.Time,
	timeout time.Duration,
) ([]event_group.EventGroup, error) {
	const Op = "GetEventGroupsWhichPendingTimeout"
	var eventGroups []event_group.EventGroup
	now := timeAbstract.Now()

	for _, eventGroupStateDB := range m.eventGroupStateTable {
		timedOut := eventGroupStateDB.State == state.Pending && now.Sub(eventGroupStateDB.UpdateAt) >= timeout
		collected := eventGroupStateDB.End && eventGroupStateDB.Amount == eventGroupStateDB.EndSeq
		if timedOut && !collected {
			if eventGroup, err := m.GetEventGroup(ctx, event_group_id.EventGroupID{
				QueueID:   eventGroupStateDB.QueueID,
				GroupName: eventGroupStateDB.GroupName,
			}); err != nil {
				return nil, err
			} else {
				eventGroups = append(eventGroups, eventGroup)
			}
		}
	}

	if len(eventGroups) == 0 {
		return nil, fault.OpError{
			Op:    Op,
			Err:   ErrUnavailable,
			Retry: config.RetryAllowed,
		}
	}

	// 因为检索的时候已经携带了条件，故无需经过聚合根方法的检验
	// 直接跟上 PendingTimeout + UpdateEventGroupState
	return eventGroups, nil
}

func (m *MemoryRepo) GetEventGroupsWhichProcessingTimeout(
	ctx context.Context,
	timeAbstract port.Time,
	timeout time.Duration,
) ([]event_group.EventGroup, error) {
	const Op = "GetEventGroupsWhichProcessingTimeout"
	var eventGroups []event_group.EventGroup
	now := timeAbstract.Now()

	for _, eventGroupStateDB := range m.eventGroupStateTable {
		timedOut := eventGroupStateDB.State == state.Processing && now.Sub(eventGroupStateDB.UpdateAt) >= timeout
		if timedOut {
			if eventGroup, err := m.GetEventGroup(ctx, event_group_id.EventGroupID{
				QueueID:   eventGroupStateDB.QueueID,
				GroupName: eventGroupStateDB.GroupName,
			}); err != nil {
				return nil, err
			} else {
				eventGroups = append(eventGroups, eventGroup)
			}
		}
	}

	if len(eventGroups) == 0 {
		return nil, fault.OpError{
			Op:    Op,
			Err:   ErrUnavailable,
			Retry: config.RetryAllowed,
		}
	}

	// 因为检索的时候已经携带了条件，故无需经过聚合根方法的检验
	// 直接跟上 ProcessingTimeout + UpdateEventGroupState
	return eventGroups, nil
}

func (m *MemoryRepo) CleanUpTimeoutTable(
	ctx context.Context,
	identifier event_group_id.EventGroupID,
	gtSeq int,
) error {
	var pks []PK
	for pk, eventTimeoutDB := range m.eventTimeoutTable {
		if sameEventGroup(eventTimeoutDB.QueueID, eventTimeoutDB.GroupName, identifier) {
			if eventTimeoutDB.Seq > gtSeq {
				pks = append(pks, pk)
			}
		}
	}
	for _, pk := range pks {
		delete(m.eventTimeoutTable, pk)
	}
	return nil
}

type MemoryTransactionManager struct{}

func (m *MemoryTransactionManager) ObtainDatabaseConnection() *sql.DB {
	return nil
}

func (m *MemoryTransactionManager) WithinTransaction(
	ctx context.Context,
	repo port.Repository,
	fn func(ctx context.Context, repo port.Repository) error,
) error {
	return fn(ctx, repo)
}
