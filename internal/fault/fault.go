package fault

import (
	"fmt"
)

type ErrorDetails map[string]any

// OpError 禁止嵌套
type OpError struct {
	Op    string
	Err   error
	Retry RetryAbility
}

func (e OpError) Error() string { return fmt.Sprintf("%s: %v", e.Op, e.Err) }

func (e OpError) Unwrap() error { return e.Err }

type RetryAbility uint8

const (
	RetryUnknown RetryAbility = iota
	RetryAllowed
	RetryForbidden
)

// 虽然此时看着 RetryAbility 用处不大，但是主要是考虑到异常和是否可重试并不是一一对应的关系
// 所以引入了 RetryAbility，即使现在效果并不明显
