package domain

import (
	"fmt"
	"regexp"
)

type EventGroupIdentifier struct {
	QueueID   QueueID
	GroupName GroupName
}

// EventGroup 作为 Event 的聚合根
// 写入的时候直接写单个 Event，读整个组的时候才读 EventGroup
// 所以读到的 End 总是为 true
// 因为直到截止消息到达之前也没啥需要保护的不变量（除非是Pending超时才走聚合根），只要保证不绕过聚合根直接删除之类的就行了
// 而且如果每次写都需要加载全部，也太浪费了而且没必要
type EventGroup struct {
	EventGroupIdentifier
	Events []Event
	State  State
	Retry  int
	End    bool
	EndSeq int
}

func (e EventGroup) IsTerminal() bool {
	return e.State.IsTerminal()
}

func (e EventGroup) transferTo(state State) (EventGroup, error) {
	// FACT 组已集齐，毕竟这个函数首次调用是在Pending -> Processing的地方，所以不去做组完整性的校验
	if err := e.State.CanTransferTo(state); err != nil {
		return EventGroup{}, err
	}
	// 因为是值接收者方法，所以不会影响原来的事件
	e.State = state
	if state == StateFailed {
		e.Retry++
	}
	return e, nil
}

func (e EventGroup) MarkProcessing() (EventGroup, error) {
	// ASSUME 需要组内有事件才有意义，且理论上不会没有事件
	if len(e.Events) == 0 {
		return EventGroup{}, NoEventsInGroupError{
			UK: fmt.Sprintf("queue_id: %d, group_name: %s", e.QueueID, e.GroupName),
		}
	}

	if converted, err := e.transferTo(StateProcessing); err != nil {
		return EventGroup{}, err
	} else {
		return converted, nil
	}
}

func (e EventGroup) markDead() (EventGroup, error) {
	if len(e.Events) == 0 {
		return EventGroup{}, NoEventsInGroupError{
			UK: fmt.Sprintf("queue_id: %d, group_name: %s", e.QueueID, e.GroupName),
		}
	}

	if converted, err := e.transferTo(StateDead); err != nil {
		return EventGroup{}, err
	} else {
		return converted, nil
	}
}

// 这样语义更清楚一些，不会混，虽然目前效果是一样的

func (e EventGroup) UnreachedTimeout() (EventGroup, error) {
	return e.markDead()
}

func (e EventGroup) PendingTimeout() (EventGroup, error) {
	return e.markDead()
}

func (e EventGroup) ProcessingTimeout(maxRetry int) (EventGroup, error) {
	return e.ApplyResult(false, maxRetry)
}

func (e EventGroup) ApplyResult(success bool, maxRetry int) (EventGroup, error) {
	// FACT 在处理返回结果时调用
	// ASSUME 需要组内有事件才有意义，且理论上不会没有事件

	if len(e.Events) == 0 {
		return EventGroup{}, NoEventsInGroupError{
			UK: fmt.Sprintf("queue_id: %d, group_name: %s", e.QueueID, e.GroupName),
		}
	}

	if success {
		if converted, err := e.transferTo(StateSuccess); err != nil {
			return EventGroup{}, err
		} else {
			return converted, nil
		}
	}

	if e.Retry == maxRetry {
		if converted, err := e.transferTo(StateDead); err != nil {
			return EventGroup{}, err
		} else {
			return converted, nil
		}
	}

	if converted, err := e.transferTo(StateFailed); err != nil {
		return EventGroup{}, err
	} else {
		return converted, nil
	}
}

// SubscriptionRule 初始化时向中间件注册各个消费者的
type SubscriptionRule map[QueueID][]*regexp.Regexp

func (e EventGroup) CanClaim(rule SubscriptionRule) bool {
	if len(e.Events) == 0 {
		return false
	}
	if regexpGroup, ok := rule[e.QueueID]; !ok {
		return false
	} else {
		for _, re := range regexpGroup {
			if re.MatchString(string(e.GroupName)) {
				return true
			}
		}
		return false
	}
}

// func (e EventGroup) TimeoutBecauseUnreachedEvent() (EventGroup, error) {
// 	// 防止把 StatePending 以外的荒唐变成 Dead
// 	if e.State != StatePending {
// 		return EventGroup{}, TimeoutConditionMismatchError{
// 			EventGroupIdentifier: e.EventGroupIdentifier,
// 			Err: TransferError{
// 				From: e.State,
// 				To:   StateDead,
// 			},
// 		}
// 	}
//
// 	converted, _ := e.transferTo(StateDead)
//
// 	// 防止把刚集齐的事件组变成 Dead
// 	if e.End && len(converted.Events) == converted.EndSeq {
// 		return EventGroup{}, TimeoutConditionMismatchError{
// 			EventGroupIdentifier: e.EventGroupIdentifier,
// 		}
// 	}
//
// 	return converted, nil
// }
