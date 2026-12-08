package domain

import (
	"errors"
	"fmt"
)

// Error 没有对业务的解释权，业务解释权只能是应用服务层异常
var Error = errors.New("domain error")

type TransferError struct {
	From State
	To   State
}

func (t TransferError) Unwrap() error { return Error }

func (t TransferError) Error() string {
	return fmt.Sprintf("From: %s, To: %s (%s)", t.From, t.To, t.Unwrap().Error())
}

type NoEventsInGroupError struct{ UK string }

func (n NoEventsInGroupError) Unwrap() error { return Error }

func (n NoEventsInGroupError) Error() string {
	return fmt.Sprintf("Table: event, UK: %v (%s)", n.UK, n.Unwrap().Error())
}
