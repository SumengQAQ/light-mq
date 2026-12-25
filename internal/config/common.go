package config

import (
	"time"
)

//go:generate go tool stringer -type=Env
type Env uint8

const (
	TEST Env = iota
	DEV
	PROD
)

var Permanent = time.Unix(0, 0)

type RetryAbility uint8

const (
	RetryUnknown RetryAbility = iota
	RetryAllowed
	RetryForbidden
)
