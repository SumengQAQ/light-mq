package repository

import (
	"errors"
	"fmt"
)

var Error = errors.New("repository error")

type UniqueKeyConflictError struct {
	Table  string
	UKInfo string
}

func (e UniqueKeyConflictError) Error() string {
	return fmt.Sprintf("Table: %s, UKInfo: %v (%s)", e.Table, e.UKInfo, e.Unwrap().Error())
}

func (e UniqueKeyConflictError) Unwrap() error {
	return Error
}

type EventStateNotFoundError struct {
	Table  string
	UKInfo string
}

func (e EventStateNotFoundError) Error() string {
	return fmt.Sprintf("Table: %s, UKInfo: %v (%s)", e.Table, e.UKInfo, e.Unwrap().Error())
}

func (e EventStateNotFoundError) Unwrap() error {
	return Error
}

type EventSeqOverflowError struct {
	Table  string
	UKInfo string
	EndSeq int
	NewSeq int
}

func (e EventSeqOverflowError) Error() string {
	return fmt.Sprintf(
		"Table: %s, UKInfo: %v, EndSeq: %d, NewSeq: %d (%s)",
		e.Table, e.UKInfo, e.EndSeq, e.NewSeq, e.Unwrap().Error(),
	)
}

func (e EventSeqOverflowError) Unwrap() error {
	return Error
}

type DuplicateEndEventError struct {
	Table  string
	UKInfo string
}

func (e DuplicateEndEventError) Error() string {
	return fmt.Sprintf("Table: %s, UKInfo: %v (%s)", e.Table, e.UKInfo, e.Unwrap().Error())
}

func (e DuplicateEndEventError) Unwrap() error {
	return Error
}
