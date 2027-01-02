package repository

import "github.com/SumengQAQ/light-mq/internal/infra"

// 仓储错误复用基础设施层的通用错误定义，这里保留原名称方便引用。
var (
	ErrNotFound     = infra.ErrNotFound
	ErrInvalidState = infra.ErrInvalidState
	ErrConflict     = infra.ErrConflict
	ErrTimeout      = infra.ErrTimeout
	ErrUnavailable  = infra.ErrUnavailable
	ErrEmpty        = infra.ErrEmpty
)
