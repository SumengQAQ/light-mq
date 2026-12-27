package gateway

import (
	"errors"
)

var (
	ErrRequestBuild = errors.New("request build failed")
	ErrRequest      = errors.New("request failed")
	ErrBadStatus    = errors.New("unexpected HTTP status")
	ErrDecode       = errors.New("response decode failed")
)
