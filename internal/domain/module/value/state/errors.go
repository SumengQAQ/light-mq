package state

import "fmt"

type ErrStateTransfer struct {
	From State
	To   State
}

func (t ErrStateTransfer) Error() string {
	return fmt.Sprintf("From: %s, To: %s", t.From, t.To)
}
