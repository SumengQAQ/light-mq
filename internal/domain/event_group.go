package domain

import (
	"fmt"
	"regexp"
)

// EventGroup 作为 Event 的聚合根
// 写入的时候直接写单个 Event，读整个组的时候才读 EventGroup
// 所以读到的 End 总是为 true
// 因为直到截止消息到达之前也没啥需要保护的不变量（除非是Pending超时才走聚合根），只要保证不绕过聚合根直接删除之类的就行了
// 而且如果每次写都需要加载全部，也太浪费了而且没必要
type EventGroup struct {
	QueueID   QueueID
	GroupName GroupName
	Events    []Event
	State     State
	Retry     int
	End       bool
	EndSeq    int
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

	if e.Retry+1 > maxRetry {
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

func (e EventGroup) IsValid() error {
	// FACT 读取到事件组之后先干这个，如果返回 false，就移入异常表（由应用服务编排）
	// ASSUME 因为读取的前提就和事件组里面有多少个事件有关，且至少有一个事件，所以没有事件要抛出异常
	if len(e.Events) == 0 {
		return NoEventsInGroupError{
			UK: fmt.Sprintf("queue_id: %d, group_name: %s", e.QueueID, e.GroupName),
		}
	}

	distinct := func(f func(e Event) any) bool {
		set := map[any]struct{}{}
		for _, event := range e.Events {
			if _, ok := set[f(event)]; ok {
				return false
			}
			set[f(event)] = struct{}{}
		}
		return true
	}

	once := func(f func(e Event) any, target any) bool {
		seen := false
		for _, event := range e.Events {
			if f(event) == target {
				if seen {
					return false
				}
				seen = true
			}
		}
		return seen
	}

	if !distinct(func(e Event) any { return e.Seq }) {
		return EventGroupIllegalError{
			Reason: "seq conflict",
			UK:     fmt.Sprintf("queue_id: %d, group_name: %s", e.QueueID, e.GroupName),
		}
	}

	// WARN 因为写入截止事件的时候会做清理，所以这个实际上也不需要了，但是暂时先留着，等到写完插入事件的部分再说
	// 而且拼凑的时候就保证了不需要检查 ∃ e ∈ EventGroup.Events: e.End = True ⇔ EventGroup.End = True ∧ EventGroup.EndSeq = e.Seq
	if !once(func(e Event) any { return e.End }, true) {
		return EventGroupIllegalError{
			Reason: "duplicate event with end == true",
			UK:     fmt.Sprintf("queue_id: %d, group_name: %s", e.QueueID, e.GroupName),
		}
	}

	return nil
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
