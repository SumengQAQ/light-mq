package event_group

import (
	"errors"
)

var (
	ErrNoEventsInEventGroup = errors.New("no events in event group")
	ErrDuplicateEndEvent    = errors.New("duplicate end event")
	ErrEventSeqExceedsEnd   = errors.New("event sequence exceeds end sequence")
	ErrCouldNotMatchAnyOne  = errors.New("could not match any of events")
)
