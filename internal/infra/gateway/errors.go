package gateway

import (
	"context"
	"errors"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/fault"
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

func wrapGatewayError(op string, err error) error {
	if err == nil {
		return nil
	}

	switch {
	case errors.Is(err, context.Canceled):
		return fault.OpError{Op: op, Err: err, Retry: config.RetryForbidden}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrTimeout):
		return fault.OpError{Op: op, Err: err, Retry: config.RetryAllowed}
	case errors.Is(err, ErrRequest):
		return fault.OpError{Op: op, Err: err, Retry: config.RetryAllowed}
	case errors.Is(err, ErrRequestBuild),
		errors.Is(err, ErrEncode),
		errors.Is(err, ErrDecode),
		errors.Is(err, ErrBadStatus):
		return fault.OpError{Op: op, Err: err, Retry: config.RetryForbidden}
	default:
		return fault.OpError{Op: op, Err: err, Retry: config.RetryUnknown}
	}
}
