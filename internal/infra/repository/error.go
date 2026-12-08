package repository

import (
	"errors"
	"fmt"
)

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

func (e UniqueKeyConflictError) Retryable() bool {
	return false
}

type EventSeqOverflowError struct {
	UK     string
	EndSeq int
	NewSeq int
}

func (e EventSeqOverflowError) Error() string {
	return fmt.Sprintf(
		"Table: event and event_state, UK: %v, EndSeq: %d, NewSeq: %d (%s)",
		e.UK, e.EndSeq, e.NewSeq, e.Unwrap().Error(),
	)
}

func (e EventSeqOverflowError) Unwrap() error {
	return Error
}

func (e EventSeqOverflowError) Retryable() bool {
	return false
}

type DuplicateEndEventError struct {
	UK string
}

func (e DuplicateEndEventError) Error() string {
	return fmt.Sprintf("Table: event and event_state, UK: %v (%s)", e.UK, e.Unwrap().Error())
}

func (e DuplicateEndEventError) Unwrap() error {
	return Error
}

func (e DuplicateEndEventError) Retryable() bool {
	return false
}

type EventStateNotFoundError struct {
	UK string
}

func (e EventStateNotFoundError) Error() string {
	return fmt.Sprintf("Table: event_state, UK: %v (%s)", e.UK, e.Unwrap().Error())
}

func (e EventStateNotFoundError) Unwrap() error {
	return Error
}

func (e EventStateNotFoundError) Retryable() bool {
	return false
}

type DataChangedError struct{}

func (e DataChangedError) Error() string {
	return "data has been changed, please try again"
}

func (e DataChangedError) Unwrap() error {
	return Error
}

func (e DataChangedError) Retryable() bool {
	return true
}

type NoEventGroupAvailableError struct{}

func (e NoEventGroupAvailableError) Error() string {
	return "no event group available, please wait a moment and try again"
}

func (e NoEventGroupAvailableError) Unwrap() error {
	return Error
}

func (e NoEventGroupAvailableError) Retryable() bool {
	return true
}
