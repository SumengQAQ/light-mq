package event

import (
	"errors"
)

var (
	ErrInvalidSequence = errors.New("event sequence must be greater than zero")
)
