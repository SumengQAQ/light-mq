package gateway

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

func assertGatewayOpFault(
	t *testing.T,
	err error,
	wantOp string,
	wantErr error,
	wantRetry config.RetryAbility,
) {
	t.Helper()

	var opErr fault.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("期望 fault.OpError，实际 %T: %v", err, err)
	}
	if opErr.Op != wantOp {
		t.Fatalf("期望 Op=%s，实际 %s", wantOp, opErr.Op)
	}
	if wantErr != nil && !errors.Is(err, wantErr) {
		t.Fatalf("期望包含 %v，实际 %v", wantErr, err)
	}
	if opErr.Retry != wantRetry {
		t.Fatalf("期望 Retry=%v，实际 %v", wantRetry, opErr.Retry)
	}
}

func TestWrapGatewayError(t *testing.T) {
	unknown := errors.New("boom")

	tests := []struct {
		name      string
		err       error
		wantErr   error
		wantRetry config.RetryAbility
	}{
		{
			name:      "nil 返回 nil",
			err:       nil,
			wantErr:   nil,
			wantRetry: config.RetryUnknown, // nil 分支不生成 OpError，单独判断
		},
		{
			name:      "context.Canceled",
			err:       context.Canceled,
			wantErr:   context.Canceled,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "context.DeadlineExceeded",
			err:       context.DeadlineExceeded,
			wantErr:   context.DeadlineExceeded,
			wantRetry: config.RetryAllowed,
		},
		{
			name:      "ErrTimeout",
			err:       ErrTimeout,
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name:      "ErrRequest",
			err:       ErrRequest,
			wantErr:   ErrRequest,
			wantRetry: config.RetryAllowed,
		},
		{
			name:      "ErrRequestBuild",
			err:       ErrRequestBuild,
			wantErr:   ErrRequestBuild,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "ErrEncode",
			err:       ErrEncode,
			wantErr:   ErrEncode,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "ErrDecode",
			err:       ErrDecode,
			wantErr:   ErrDecode,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "ErrBadStatus",
			err:       ErrBadStatus,
			wantErr:   ErrBadStatus,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "被 fmt.Errorf 包装后的错误仍能分类",
			err:       fmt.Errorf("bad status code 500: %w", ErrBadStatus),
			wantErr:   ErrBadStatus,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "未知错误",
			err:       unknown,
			wantErr:   unknown,
			wantRetry: config.RetryUnknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := wrapGatewayError("TestOp", tt.err)
			if tt.err == nil {
				if got != nil {
					t.Fatalf("期望 nil，实际 %v", got)
				}
				return
			}
			assertGatewayOpFault(t, got, "TestOp", tt.wantErr, tt.wantRetry)
		})
	}
}
