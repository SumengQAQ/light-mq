package domain

import (
	"errors"
	"fmt"
)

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

type EventGroupIllegalError struct {
	Reason string
	UK     string
}

func (n EventGroupIllegalError) Unwrap() error { return Error }

func (n EventGroupIllegalError) Error() string {
	return fmt.Sprintf("Reason: %s, UK: %v (%s)", n.Reason, n.UK, n.Unwrap().Error())
}
