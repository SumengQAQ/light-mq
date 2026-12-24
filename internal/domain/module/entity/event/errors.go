package event

import (
	"errors"
)

var (
	ErrInvalidSequence = errors.New(
		"event sequence must be greater than zero",
	)

	ErrEventSequenceAlreadyExists = errors.New(
		"event sequence already exists",
	)

	ErrEventSeqExceedsEnd = errors.New(
		"event sequence exceeds end sequence",
	)
)
