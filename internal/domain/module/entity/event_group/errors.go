package event_group

import (
	"errors"
)

var (
	ErrNoEventsInEventGroup = errors.New("no events in event group")
	ErrDuplicateEndEvent    = errors.New("duplicate end event")
	ErrEventSeqExceedsEnd   = errors.New("event sequence exceeds end sequence")
)

var (
	ErrNotFound      = errors.New("not found")
	ErrAlreadyExists = errors.New("already exists")
	ErrInvalidState  = errors.New("invalid state")
	ErrConflict      = errors.New("conflict")
	ErrTimeout       = errors.New("timeout")
	ErrUnavailable   = errors.New("unavailable")
)
