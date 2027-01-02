package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/fault"
	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
)

func assertFault(t *testing.T, err error, wantErr error, wantRetry config.RetryAbility) {
	t.Helper()

	var opErr fault.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("期望 fault.OpError，实际 %T: %v", err, err)
	}
	if wantErr != nil && !errors.Is(err, wantErr) {
		t.Fatalf("期望包含 %v，实际 %v", wantErr, err)
	}
	if opErr.Retry != wantRetry {
		t.Fatalf("期望 Retry=%v，实际 %v", wantRetry, opErr.Retry)
	}
}

func TestWrapDBError(t *testing.T) {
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
			wantRetry: config.RetryUnknown, // nil 分支不会生成 OpError，单独判断
		},
		{
			name:      "sql.ErrNoRows",
			err:       sql.ErrNoRows,
			wantErr:   ErrNotFound,
			wantRetry: config.RetryForbidden,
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
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name:      "MySQL 1213 死锁",
			err:       &mysql.MySQLError{Number: 1213},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name:      "MySQL 1205 锁等待超时",
			err:       &mysql.MySQLError{Number: 1205},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name:      "MySQL 1062 唯一键冲突",
			err:       &mysql.MySQLError{Number: 1062},
			wantErr:   ErrConflict,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "MySQL 1406 数据过长",
			err:       &mysql.MySQLError{Number: 1406},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "MySQL 1264 数据越界",
			err:       &mysql.MySQLError{Number: 1264},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "MySQL 1048 缺少值",
			err:       &mysql.MySQLError{Number: 1048},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "MySQL 1364 缺少默认值",
			err:       &mysql.MySQLError{Number: 1364},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "MySQL 1064 语法错误",
			err:       &mysql.MySQLError{Number: 1064},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "driver.ErrBadConn",
			err:       driver.ErrBadConn,
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name:      "sql.ErrConnDone",
			err:       sql.ErrConnDone,
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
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
			got := wrapDBError("TestOp", tt.err)
			if tt.err == nil {
				if got != nil {
					t.Fatalf("期望 nil，实际 %v", got)
				}
				return
			}
			assertFault(t, got, tt.wantErr, tt.wantRetry)
		})
	}
}

// faultyDBTX 是按方法注入错误的 DBTX 假实现。
// 某个 *Err 字段不为 nil 时，对应方法直接返回该错误；
// 某个 *Fn 字段不为 nil 时，对应方法交给它处理（用于定制成功返回值）；
// 两者都没设置时按“调用成功”返回。
type faultyDBTX struct {
	execErr      error
	getErr       error
	selectErr    error
	namedExecErr error

	execFn      func(query string, args ...any) (sql.Result, error)
	getFn       func(dest any, query string, args ...any) error
	selectFn    func(dest any, query string, args ...any) error
	namedExecFn func(query string, arg any) (sql.Result, error)
}

var _ DBTX = (*faultyDBTX)(nil)

type fakeResult struct {
	rowsAffected    int64
	rowsAffectedErr error
}

func (r fakeResult) LastInsertId() (int64, error) { return 0, nil }
func (r fakeResult) RowsAffected() (int64, error) {
	return r.rowsAffected, r.rowsAffectedErr
}

func (f *faultyDBTX) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	if f.execErr != nil {
		return nil, f.execErr
	}
	if f.execFn != nil {
		return f.execFn(query, args...)
	}
	return fakeResult{rowsAffected: 1}, nil
}

func (f *faultyDBTX) GetContext(_ context.Context, dest any, query string, args ...any) error {
	if f.getErr != nil {
		return f.getErr
	}
	if f.getFn != nil {
		return f.getFn(dest, query, args...)
	}
	return nil
}

func (f *faultyDBTX) SelectContext(_ context.Context, dest any, query string, args ...any) error {
	if f.selectErr != nil {
		return f.selectErr
	}
	if f.selectFn != nil {
		return f.selectFn(dest, query, args...)
	}
	return nil
}

func (f *faultyDBTX) QueryRowxContext(context.Context, string, ...any) *sqlx.Row {
	panic("faultyDBTX.QueryRowxContext not implemented")
}

func (f *faultyDBTX) NamedExecContext(_ context.Context, query string, arg any) (sql.Result, error) {
	if f.namedExecErr != nil {
		return nil, f.namedExecErr
	}
	if f.namedExecFn != nil {
		return f.namedExecFn(query, arg)
	}
	return fakeResult{rowsAffected: 1}, nil
}

func TestFindClaimableGroupIDWrapsDBError(t *testing.T) {
	tests := []struct {
		name      string
		dbErr     error
		wantErr   error
		wantRetry config.RetryAbility
	}{
		{
			name:      "查询超时",
			dbErr:     context.DeadlineExceeded,
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name:      "死锁",
			dbErr:     &mysql.MySQLError{Number: 1213},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := NewMySQLRepo(&faultyDBTX{selectErr: tt.dbErr})

			ids, err := repo.FindClaimableGroupID(context.Background(), 1)
			if ids != nil {
				t.Fatalf("出错时不应返回候选，实际 %+v", ids)
			}
			assertFault(t, err, tt.wantErr, tt.wantRetry)
		})
	}
}
