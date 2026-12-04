package domain

import (
	"bytes"
	"fmt"
	"regexp"
	"slices"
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
	// 1. 被分派，状态为Processing，消费者处理后为Failed，但是返回结果未到，称为A，A.Retry = 1
	// 2. Processing超时，转为Failed，再次被重发状态为Processing，仍为Failed，但是返回结果未到，称为B，B.Retry = 2
	// 3. Processing超时，转为Failed，再次被重发状态为Processing，仍为Failed，但是返回结果未到，称为C，B.Retry = 3
	// 4. 此时ABC可以任意顺序返回，只要保证Retry是单调递增的，结果就是收敛的
	// 因此此处仍需比较Retry，StateFailed → StateFailed只是状态转移的必要条件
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

type Result struct {
	QueueID   QueueID
	GroupName GroupName
	Success   bool
}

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
type SubscriptionRule map[QueueID][]regexp.Regexp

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

	state := events[0].State
	if err := state.CanTransferTo(StateProcessing); err != nil {
		return nil, err
	}
	// 是浅拷贝，理论上Payload没人会去动，但是额外给Payload处理一下
	inProcessing := slices.Clone(events)
	for _, event := range inProcessing {
		event.State = StateProcessing
		event.Payload = bytes.Clone(event.Payload)
	}
	return inProcessing, nil
}

const MaxRetry = 5

// TODO 所以校验组状态合法性的规则也应该写到这里

// ApplyResult 实际上是先根据Result从数据库中读出来这个事件组，然后使用ApplyResult更新再存进去
// 此函数仅返回更改后的事件组，落库的时候仍需条件更新
// 不返回error，对事件组状态的校验均收口至从数据库读取时，若组状态异常，在异常表中记录这个组，读取的时候不读取存在于异常表中的组
// 然后定期扫描，把异常表中的提及的组修复，并从异常表中移除
func ApplyResult(events []Event, success bool) []Event {
	if len(events) == 0 {
		return nil
	}

	if success {
		for _, event := range events {
			event.State = StateSuccess
		}
		return events
	}

	curRetry := events[0].Retry
	if curRetry+1 > MaxRetry {
		for _, event := range events {
			event.State = StateDead
		}
	} else {
		for _, event := range events {
			event.Retry += 1
			event.State = StateFailed
		}
	}
	return events
}
