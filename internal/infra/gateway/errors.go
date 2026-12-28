package gateway

import (
	"errors"

	"github.com/SumengQAQ/light-mq/internal/infra"
)

var (
	ErrRequestBuild = errors.New("request build failed")
	ErrEncode       = errors.New("request encode failed")
	ErrRequest      = infra.ErrUnavailable
	ErrBadStatus    = infra.ErrBadResponse
	ErrDecode       = errors.New("response decode failed")
	ErrTimeout      = infra.ErrTimeout
)
