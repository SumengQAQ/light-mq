package repository

import (
	"errors"
)

// type UniqueKeyConflictError struct {
// 	Table string
// 	UK    string
// }
//
// func (e UniqueKeyConflictError) Error() string {
// 	return fmt.Sprintf("Table: %s, UK: %v", e.Table, e.UK)
// }
//
// type EventStateNotFoundError struct {
// 	identifier.EventGroupID
// }
//
// func (e EventStateNotFoundError) Error() string {
// 	return fmt.Sprintf("Table: event_state, EventGroupID: %v", e.EventGroupID)
// }
//
// type DataChangedError struct{}
//
// func (e DataChangedError) Error() string {
// 	return "data has been changed, please try again"
// }
//
// type NoEventGroupAvailableError struct{}
//
// func (e NoEventGroupAvailableError) Error() string {
// 	return "no event group available, please wait a moment and try again"
// }

var (
	ErrNotFound      = errors.New("not found")
	ErrAlreadyExists = errors.New("already exists")
	ErrInvalidState  = errors.New("invalid state")
	ErrConflict      = errors.New("conflict")
	ErrTimeout       = errors.New("timeout")
	ErrUnavailable   = errors.New("unavailable")
)
