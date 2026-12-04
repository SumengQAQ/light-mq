package domain

import (
	"bytes"
	"fmt"
	"regexp"
)

type State string

const (
	StatePending    State = "Pending"
	StateProcessing State = "Processing"
	StateSuccess    State = "Success"
	StateFailed     State = "Failed"
	StateDead       State = "Dead"
)

type TransferError struct {
	From State
	To   State
	Err  error
}

func (t TransferError) Unwrap() error { return t.Err }

func (t TransferError) Error() string {
	return fmt.Sprintf("transfer error, from: %s, to: %s", t.From, t.To)
}

// StateTransitionMatrix from: to: bool
var StateTransitionMatrix = map[State]map[State]bool{
	StatePending: {StatePending: false, StateProcessing: true,
		StateSuccess: false, StateFailed: false, StateDead: false,
	},
	StateProcessing: {
		StatePending: false, StateProcessing: false,
		StateSuccess: true, StateFailed: true, StateDead: true,
	},
	StateSuccess: {
		StatePending: false, StateProcessing: false,
		StateSuccess: false, StateFailed: false, StateDead: false,
	},
	// NOTE StateFailed → StateFailed
	// 不把整个事件组返回，只返回这个事件组处理失败还是成功，这样就不需要考虑Retry的比较问题
	// 无需额外条件，已保证Retry是单增的
	StateFailed: {
		StatePending: false, StateProcessing: true,
		StateSuccess: false, StateFailed: true, StateDead: false,
	},
	StateDead: {
		StatePending: false, StateProcessing: false,
		StateSuccess: false, StateFailed: false, StateDead: false,
	},
}

func (from State) CanTransferTo(to State) error {
	if StateTransitionMatrix[from][to] {
		return nil
	}
	return &TransferError{From: from, To: to}
}

type (
	MessageID string
	QueueID   int
	// GroupName  使用了 regexp.Regexp 的 MatchString，是为了与 MessageID 等相同原始类型的区分，不代表可修改底层类型
	GroupName string
)

// Event 这个在数据库里面的时候还是用个外键啥的吧，把公共的部分提取出来得了
// 这样的话 CheckEventGroupIsValid 也能少检查一些
type Event struct {
	MessageID MessageID
	QueueID   QueueID
	GroupName GroupName
	Seq       int
	End       bool
	State     State
	Retry     int
	Payload   []byte
}

func (e Event) IsTerminal() bool {
	return e.State == StateSuccess || e.State == StateDead
}

func (e Event) TransferTo(state State) (Event, error) {
	if err := e.State.CanTransferTo(state); err != nil {
		return Event{}, err
	}
	// 因为是值接收者方法，所以不会影响原来的事件
	e.State = state
	e.Payload = bytes.Clone(e.Payload)
	return e, nil
}

type Result struct {
	QueueID   QueueID
	GroupName GroupName
	Success   bool
}

// IsComplete 这个函数有啥用吗，我从数据库读的时候就肯定是只读收集完毕的事件组，那就没有必要再校验一遍了……
func IsComplete(events []Event) bool {
	if len(events) == 0 {
		return false
	}

	endSeq := 0
	for _, event := range events {
		if event.End {
			// NOTE 这块其实没必要，要是按这种思路的话，岂不是每个地方都要检查这一个组里面的状态是否一致？
			// 写入数据库的时候如果这个事件是end，那就要检查这组是不是已经有end事件了
			// 1. 这组没end事件，直接写入
			// 2. 这组有end事件，且新到达的end事件的seq较大，不写入
			// 3. 这组有end事件，且新到达是end事件的seq较小，写入并清理（ADR-0004）
			// 看来写入end事件的时候要把这个事件组锁住才行，否则会出现写偏斜
			// 在同一组内不应该出现这么多end事件，即使出现了多个end事件，也只是锁这一组而已，影响范围可控
			// if endSeq != 0 {
			// 	return false
			// }
			endSeq = event.Seq
		}
	}

	if endSeq == 0 || len(events) != endSeq {
		return false
	}

	seen := make(map[int]struct{}, len(events))
	for _, event := range events {
		if event.Seq < 1 || event.Seq > endSeq {
			return false
		}
		seen[event.Seq] = struct{}{}
	}

	for seq := 1; seq <= endSeq; seq++ {
		if _, ok := seen[seq]; !ok {
			return false
		}
	}

	return true
}

// SubscriptionRule 初始化时向中间件注册各个消费者的
type SubscriptionRule map[QueueID][]*regexp.Regexp

func CanClaim(events []Event, rule SubscriptionRule) bool {
	if len(events) == 0 {
		return false
	}

	queueID := events[0].QueueID
	groupName := events[0].GroupName
	if regexpGroup, ok := rule[queueID]; !ok {
		return false
	} else {
		for _, re := range regexpGroup {
			if re.MatchString(string(groupName)) {
				return true
			}
		}
		return false
	}
}

func MarkProcessing(events []Event) ([]Event, error) {
	if len(events) == 0 {
		return nil, nil
	}

	inProcessing := make([]Event, len(events))
	for i := range len(events) {
		if converted, err := events[i].TransferTo(StateProcessing); err != nil {
			return nil, err
		} else {
			inProcessing[i] = converted
		}
	}
	return inProcessing, nil
}

func CheckEventGroupIsValid(events []Event) bool {
	if len(events) == 0 {
		return true
	}

	all := func(f func(e Event) bool) bool {
		for _, event := range events {
			if !f(event) {
				return false
			}
		}
		return true
	}

	distinct := func(f func(e Event) any) bool {
		set := map[any]struct{}{}
		for _, event := range events {
			if _, ok := set[f(event)]; ok {
				return false
			}
			set[f(event)] = struct{}{}
		}
		return true
	}

	once := func(f func(e Event) any, target any) bool {
		count := 0
		for _, event := range events {
			if f(event) == target {
				count++
			}
		}
		return count == 1
	}

	if !all(func(e Event) bool { return e.QueueID == events[0].QueueID }) ||
		!all(func(e Event) bool { return e.GroupName == events[0].GroupName }) ||
		!all(func(e Event) bool { return e.State == events[0].State }) ||
		!all(func(e Event) bool { return e.Retry == events[0].Retry }) {
		return false
	}

	if !distinct(func(e Event) any { return e.MessageID }) ||
		!distinct(func(e Event) any { return e.Seq }) {
		return false
	}

	if !once(func(e Event) any { return e.End }, true) {
		return false
	}

	return true
}

// ApplyResult 实际上是先根据Result从数据库中读出来这个事件组，然后使用ApplyResult更新再存进去
// 如果返货了错误，就不尝试更新数据库了
//
// 落库的时候不需要条件更新了（理论上不需要了，就算多个携程也影响不到同一个事件组，因为处理的时候会给这个事件组加锁）
// 之前说的状态回退的问题是 StateSuccess / StateDead 变成 StateFailed，现在执行此函数会直接返回错误，然后就不去更新数据库了
//
// 对事件组状态的校验均收口至从数据库读取时，若组状态异常，在异常表中记录这个组，读取的时候不读取存在于异常表中的组
// 然后定期扫描，把异常表中的提及的组修复，并从异常表中移除
func ApplyResult(events []Event, success bool, maxRetry int) ([]Event, error) {
	if len(events) == 0 {
		return nil, nil
	}

	convertedEventGroup := make([]Event, len(events))

	if success {
		for i := range len(events) {
			if converted, err := events[i].TransferTo(StateSuccess); err != nil {
				return nil, err
			} else {
				convertedEventGroup[i] = converted
			}
		}
		return convertedEventGroup, nil
	}

	for i := range len(events) {
		if events[i].Retry+1 > maxRetry {
			if converted, err := events[i].TransferTo(StateDead); err != nil {
				return nil, err
			} else {
				convertedEventGroup[i] = converted
			}
		} else {
			if converted, err := events[i].TransferTo(StateFailed); err != nil {
				return nil, err
			} else {
				converted.Retry += 1
				convertedEventGroup[i] = converted
			}
		}
	}

	return convertedEventGroup, nil
}
