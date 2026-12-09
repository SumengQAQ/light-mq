package repository

import (
	"errors"
	"fmt"

	"github.com/SumengQAQ/light-mq/internal/domain"
)

// Error 没有对业务的解释权，业务解释权只能是应用服务层异常
var Error = errors.New("repository error")

type UniqueKeyConflictError struct {
	Table string
	UK    string
}

func (e UniqueKeyConflictError) Error() string {
	return fmt.Sprintf("Table: %s, UK: %v (%s)", e.Table, e.UK, e.Unwrap().Error())
}

func (e UniqueKeyConflictError) Unwrap() error {
	return Error
}

type EventSeqOverflowError struct {
	EventGroupIdentifier domain.EventGroupIdentifier
	EndSeq               int
	NewSeq               int
}

func (e EventSeqOverflowError) Error() string {
	return fmt.Sprintf(
		"Table: event and event_state, EventGroupIdentifier: %v, EndSeq: %d, NewSeq: %d (%s)",
		e.EventGroupIdentifier, e.EndSeq, e.NewSeq, e.Unwrap().Error(),
	)
}

func (e EventSeqOverflowError) Unwrap() error {
	return Error
}

type DuplicateEndEventError struct {
	EventGroupIdentifier domain.EventGroupIdentifier
}

func (e DuplicateEndEventError) Error() string {
	return fmt.Sprintf("Table: event and event_state, EventGroupIdentifier: %v (%s)", e.EventGroupIdentifier, e.Unwrap().Error())
}

func (e DuplicateEndEventError) Unwrap() error {
	return Error
}

type EventStateNotFoundError struct {
	EventGroupIdentifier domain.EventGroupIdentifier
}

func (e EventStateNotFoundError) Error() string {
	return fmt.Sprintf("Table: event_state, EventGroupIdentifier: %v (%s)", e.EventGroupIdentifier, e.Unwrap().Error())
}

func (e EventStateNotFoundError) Unwrap() error {
	return Error
}

type DataChangedError struct{}

func (e DataChangedError) Error() string {
	return "data has been changed, please try again"
}

func (e DataChangedError) Unwrap() error {
	return Error
}

type NoEventGroupAvailableError struct{}

func (e NoEventGroupAvailableError) Error() string {
	return "no event group available, please wait a moment and try again"
}

func (e NoEventGroupAvailableError) Unwrap() error {
	return Error
}
