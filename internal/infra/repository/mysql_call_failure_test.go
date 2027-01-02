package repository

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/go-sql-driver/mysql"
)

// TestMySQLRepoCallFailures 验证 mysql.go 的每个导出方法在数据库调用失败时，
// 都通过 wrapDBError 给出正确的错误分类和重试能力。
// 这一层不连接真实 MySQL，只观察方法对 DBTX 返回错误的处理。
func TestMySQLRepoCallFailures(t *testing.T) {
	ctx := context.Background()
	mt := &MockTime{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group"}

	deadlineErr := context.DeadlineExceeded
	deadlockErr := &mysql.MySQLError{Number: 1213}
	unknownErr := errors.New("boom")

	tests := []struct {
		name      string
		db        *faultyDBTX
		call      func(repo *MySQLRepo) error
		wantErr   error
		wantRetry config.RetryAbility
	}{
		{
			name: "AddNewEvent 查询组状态超时",
			db:   &faultyDBTX{getErr: deadlineErr},
			call: func(repo *MySQLRepo) error {
				return repo.AddNewEvent(ctx, event.Event{
					EventID:      "e1",
					EventGroupID: id,
					Seq:          1,
					Payload:      []byte("x"),
				}, mt)
			},
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "AddNewEvent 查询组状态死锁",
			db:   &faultyDBTX{getErr: deadlockErr},
			call: func(repo *MySQLRepo) error {
				return repo.AddNewEvent(ctx, event.Event{
					EventID:      "e1",
					EventGroupID: id,
					Seq:          1,
					Payload:      []byte("x"),
				}, mt)
			},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "UpdateEventGroupState 更新死锁",
			db:   &faultyDBTX{execErr: deadlockErr},
			call: func(repo *MySQLRepo) error {
				return repo.UpdateEventGroupState(ctx, event_group.EventGroup{
					EventGroupID: id,
					State:        state.Pending,
				}, mt)
			},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "GetEventGroup 查询组状态超时",
			db:   &faultyDBTX{getErr: deadlineErr},
			call: func(repo *MySQLRepo) error {
				group, err := repo.GetEventGroup(ctx, id)
				if group.GroupName != "" {
					t.Errorf("失败时不应返回事件组，实际 %+v", group)
				}
				return err
			},
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "GetEventGroup 加载事件列表失败",
			db: &faultyDBTX{
				getFn: func(dest any, _ string, _ ...any) error {
					*(dest.(*EventGroupStateDB)) = EventGroupStateDB{
						QueueID:   1,
						GroupName: "group",
						State:     state.Pending.String(),
					}
					return nil
				},
				selectErr: unknownErr,
			},
			call: func(repo *MySQLRepo) error {
				group, err := repo.GetEventGroup(ctx, id)
				if group.GroupName != "" {
					t.Errorf("失败时不应返回事件组，实际 %+v", group)
				}
				return err
			},
			wantErr:   unknownErr,
			wantRetry: config.RetryUnknown,
		},
		{
			name: "GetEventGroupWithoutTerminal 查询组状态死锁",
			db:   &faultyDBTX{getErr: deadlockErr},
			call: func(repo *MySQLRepo) error {
				group, err := repo.GetEventGroupWithoutTerminal(ctx, id)
				if group.GroupName != "" {
					t.Errorf("失败时不应返回事件组，实际 %+v", group)
				}
				return err
			},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "GetEventGroupWithoutTerminal 加载事件列表超时",
			db: &faultyDBTX{
				getFn: func(dest any, _ string, _ ...any) error {
					*(dest.(*EventGroupStateDB)) = EventGroupStateDB{
						QueueID:   1,
						GroupName: "group",
						State:     state.Processing.String(),
					}
					return nil
				},
				selectErr: deadlineErr,
			},
			call: func(repo *MySQLRepo) error {
				group, err := repo.GetEventGroupWithoutTerminal(ctx, id)
				if group.GroupName != "" {
					t.Errorf("失败时不应返回事件组，实际 %+v", group)
				}
				return err
			},
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "EnableEventTimer 批量写入缺口计时死锁",
			db:   &faultyDBTX{namedExecErr: deadlockErr},
			call: func(repo *MySQLRepo) error {
				// leSeq=2 时先走 NamedExecContext 写 seq=1 的缺口计时
				return repo.EnableEventTimer(ctx, id, mt, 2, 30*time.Second)
			},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "EnableEventTimer 写入到达位置失败",
			db:   &faultyDBTX{execErr: unknownErr},
			call: func(repo *MySQLRepo) error {
				// leSeq=1 时没有缺口，直接走 ExecContext 写 seq=1 的 Permanent
				return repo.EnableEventTimer(ctx, id, mt, 1, 30*time.Second)
			},
			wantErr:   unknownErr,
			wantRetry: config.RetryUnknown,
		},
		{
			name: "GetEventGroupsWhichUnreachedTimeout 扫描超时表超时",
			db:   &faultyDBTX{selectErr: deadlineErr},
			call: func(repo *MySQLRepo) error {
				groups, err := repo.GetEventGroupsWhichUnreachedTimeout(ctx, mt)
				if groups != nil {
					t.Errorf("失败时不应返回候选，实际 %+v", groups)
				}
				return err
			},
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "GetEventGroupsWhichPendingTimeout 查询待处理超时组死锁",
			db:   &faultyDBTX{selectErr: deadlockErr},
			call: func(repo *MySQLRepo) error {
				groups, err := repo.GetEventGroupsWhichPendingTimeout(ctx, mt, time.Minute)
				if groups != nil {
					t.Errorf("失败时不应返回候选，实际 %+v", groups)
				}
				return err
			},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "GetEventGroupsWhichProcessingTimeout 查询处理中超时组超时",
			db:   &faultyDBTX{selectErr: deadlineErr},
			call: func(repo *MySQLRepo) error {
				groups, err := repo.GetEventGroupsWhichProcessingTimeout(ctx, mt, time.Minute)
				if groups != nil {
					t.Errorf("失败时不应返回候选，实际 %+v", groups)
				}
				return err
			},
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "CleanUpTimeoutTable 清理计时表失败",
			db:   &faultyDBTX{execErr: deadlockErr},
			call: func(repo *MySQLRepo) error {
				return repo.CleanUpTimeoutTable(ctx, id, 1)
			},
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := NewMySQLRepo(tt.db)
			err := tt.call(repo)
			assertFault(t, err, tt.wantErr, tt.wantRetry)
		})
	}
}
