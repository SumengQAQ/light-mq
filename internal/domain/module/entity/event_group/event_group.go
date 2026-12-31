package event_group

import (
	"context"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

// EventGroup 作为 Event 的聚合根
// 写入的时候直接写单个 Event，读整个组的时候才读 EventGroup
// 所以读到的 End 总是为 true
// 因为直到截止消息到达之前也没啥需要保护的不变量（除非是Pending超时才走聚合根），只要保证不绕过聚合根直接删除之类的就行了
// 而且如果每次写都需要加载全部，也太浪费了而且没必要
type EventGroup struct {
	event_group_id.EventGroupID
	Events []event.Event
	state.State
	Retry int
}

func NewEventGroup(
	eventGroupId event_group_id.EventGroupID,
	events []event.Event,
	state state.State,
	retry int,
) (EventGroup, error) {
	const Op = "NewEventGroup"
	if len(events) == 0 {
		return EventGroup{}, fault.OpError{
			Op:    Op,
			Err:   ErrNoEventsInEventGroup,
			Retry: config.RetryForbidden,
		}
	}
	return EventGroup{
		EventGroupID: eventGroupId,
		Events:       events,
		State:        state,
		Retry:        retry,
	}, nil
}

func (e EventGroup) IsTerminal() bool {
	return e.State.IsTerminal()
}

func (e EventGroup) IsEnd() bool {
	for _, elem := range e.Events {
		if elem.End {
			return true
		}
	}
	return false
}

func (e EventGroup) GetEndSeq() int {
	for _, elem := range e.Events {
		if elem.End {
			return elem.Seq
		}
	}
	return 0
}

func (e EventGroup) transferTo(state state.State) (EventGroup, error) {
	// FACT 组已集齐，毕竟这个函数首次调用是在Pending -> Processing的地方，所以不去做组完整性的校验
	if err := e.State.CanTransferTo(state); err != nil {
		return EventGroup{}, err
	}
	// 因为是值接收者方法，所以不会影响原来的事件
	e.State = state
	return e, nil
}

func (e EventGroup) MarkProcessing() (EventGroup, error) {
	if converted, err := e.transferTo(state.Processing); err != nil {
		return EventGroup{}, err
	} else {
		return converted, nil
	}
}

func (e EventGroup) markDead() (EventGroup, error) {
	if converted, err := e.transferTo(state.Dead); err != nil {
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
	if success {
		if converted, err := e.transferTo(state.Success); err != nil {
			return EventGroup{}, err
		} else {
			return converted, nil
		}
	}

	if e.Retry == maxRetry {
		if converted, err := e.transferTo(state.Dead); err != nil {
			return EventGroup{}, err
		} else {
			return converted, nil
		}
	}

	if converted, err := e.transferTo(state.Failed); err != nil {
		return EventGroup{}, err
	} else {
		converted.Retry++
		return converted, nil
	}
}

func (e EventGroup) GetClaim(
	handlerSubscriptions []subscription.HandlerSubscription,
) (func(context.Context, []byte) error, error) {
	const Op = "EventGroup.GetClaim"
	for _, elem := range handlerSubscriptions {
		if elem.CanClaim(e.QueueID, e.GroupName) {
			return elem.Send, nil
		}
	}
	return func(ctx context.Context, data []byte) error {
			return nil
		}, fault.OpError{
			Op:    Op,
			Err:   ErrCouldNotMatchAnyOne,
			Retry: config.RetryForbidden,
		}
}
