package domain

type State string

const (
	StatePending    State = "Pending"
	StateProcessing State = "Processing"
	StateSuccess    State = "Success"
	StateFailed     State = "Failed"
	StateDead       State = "Dead"
)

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

func (s State) IsTerminal() bool {
	return s == StateSuccess || s == StateDead
}

func (s State) CanTransferTo(to State) error {
	if StateTransitionMatrix[s][to] {
		return nil
	}
	return &TransferError{From: s, To: to}
}
