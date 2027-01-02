package infra

import "errors"

// 基础设施层共用的错误。
//
// 网关和仓储在语义相同时复用这里的错误值，具体是哪一层、哪个操作出的问题，
// 由 fault.OpError 的 Op 字段区分。
var (
	ErrNotFound     = errors.New("not found")
	ErrInvalidState = errors.New("invalid state")
	ErrConflict     = errors.New("conflict")
	ErrTimeout      = errors.New("timeout")
	ErrUnavailable  = errors.New("unavailable")
	// ErrEmpty 表示查询成功但没有符合条件的数据，空集合不是基础设施故障。
	ErrEmpty       = errors.New("empty")
	ErrBadResponse = errors.New("bad response")
)
