package state

import (
	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

//go:generate go tool stringer -type=State -trimprefix=State
type State uint8

const (
	Pending State = iota
	Processing
	Success
	Failed
	Dead
)

// TransitionMatrix from: to: bool
var TransitionMatrix = map[State]map[State]bool{
	Pending: {Pending: false, Processing: true,
		Success: false, Failed: false, Dead: true,
	},
	Processing: {
		Pending: false, Processing: false,
		Success: true, Failed: true, Dead: true,
	},
	Success: {
		Pending: false, Processing: false,
		Success: false, Failed: false, Dead: false,
	},
	// NOTE StateFailed → StateFailed
	// 不把整个事件组返回，只返回这个事件组处理失败还是成功，这样就不需要考虑Retry的比较问题
	// 无需额外条件，已保证Retry是单增的
	Failed: {
		Pending: false, Processing: true,
		Success: true, Failed: true, Dead: true,
	},
	Dead: {
		Pending: false, Processing: false,
		Success: false, Failed: false, Dead: false,
	},
}

func (s State) IsTerminal() bool {
	return s == Success || s == Dead
}

func (s State) CanTransferTo(to State) error {
	const Op = "CanTransferTo"
	if TransitionMatrix[s][to] {
		return nil
	}
	return fault.OpError{
		Op:    Op,
		Err:   ErrInvalidStateTransition,
		Retry: config.RetryForbidden,
	}
}

func ParseState(str string) State {
	switch str {
	case "Pending":
		return Pending
	case "Processing":
		return Processing
	case "Success":
		return Success
	case "Failed":
		return Failed
	case "Dead":
		return Dead
	default:
		panic("invalid state: " + str)
	}
}
