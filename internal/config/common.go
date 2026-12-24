package config

//go:generate go tool stringer -type=Env
type Env uint8

const (
	TEST Env = iota
	DEV
	PROD
)
