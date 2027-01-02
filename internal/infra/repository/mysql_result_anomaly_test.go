package repository

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/go-sql-driver/mysql"
)

// candidateRow 必须和 mysql.go 中候选查询的匿名结构体字段与 tag 完全一致，
// 才能通过类型断言把假查询结果填进 SelectContext 的 dest。
type candidateRow = struct {
	QueueID   types.QueueID   `db:"queue_id"`
	GroupName types.GroupName `db:"group_name"`
}

func fillGroupState(stateDB EventGroupStateDB) func(dest any, query string, args ...any) error {
	return func(dest any, _ string, _ ...any) error {
		*(dest.(*EventGroupStateDB)) = stateDB
		return nil
	}
}

func fillCandidates(dest any, names ...string) {
	rows := make([]candidateRow, 0, len(names))
	for _, name := range names {
		rows = append(rows, candidateRow{QueueID: 1, GroupName: types.GroupName(name)})
	}
	*(dest.(*[]candidateRow)) = rows
}

// failOnExec 只在 SQL 包含指定片段时返回错误，其余语句按执行成功处理。
func failOnExec(contains string, err error) func(query string, args ...any) (sql.Result, error) {
	return func(query string, _ ...any) (sql.Result, error) {
		if strings.Contains(query, contains) {
			return nil, err
		}
		return fakeResult{rowsAffected: 1}, nil
	}
}

func groupStateDB(stateDB EventGroupStateDB, execFn func(string, ...any) (sql.Result, error)) *faultyDBTX {
	return &faultyDBTX{
		getFn:  fillGroupState(stateDB),
		execFn: execFn,
	}
}

func newAddEventTestEvent(end bool, seq int) event.Event {
	return event.Event{
		EventID:      "e1",
		EventGroupID: event_group_id.EventGroupID{QueueID: 1, GroupName: "group"},
		Seq:          seq,
		End:          end,
		Payload:      []byte("x"),
	}
}

// TestMySQLRepoNoRowsBecomesNotFound 验证查询成功返回 sql.ErrNoRows 时被归为 ErrNotFound。
func TestMySQLRepoNoRowsBecomesNotFound(t *testing.T) {
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group"}
	repo := NewMySQLRepo(&faultyDBTX{getErr: sql.ErrNoRows})

	_, err := repo.GetEventGroup(ctx, id)
	assertFault(t, err, ErrNotFound, config.RetryForbidden)

	_, err = repo.GetEventGroupWithoutTerminal(ctx, id)
	assertFault(t, err, ErrNotFound, config.RetryForbidden)
}

// TestMySQLRepoUpdateEventGroupStateRowsAffectedAnomalies
// 验证 UPDATE 执行成功但影响行数异常时的处理。
func TestMySQLRepoUpdateEventGroupStateRowsAffectedAnomalies(t *testing.T) {
	ctx := context.Background()
	mt := &MockTime{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	group := event_group.EventGroup{
		EventGroupID: event_group_id.EventGroupID{QueueID: 1, GroupName: "group"},
		State:        state.Pending,
	}

	t.Run("影响行数为 0 视为组不存在", func(t *testing.T) {
		repo := NewMySQLRepo(&faultyDBTX{
			execFn: func(string, ...any) (sql.Result, error) {
				return fakeResult{rowsAffected: 0}, nil
			},
		})
		err := repo.UpdateEventGroupState(ctx, group, mt)
		assertFault(t, err, ErrNotFound, config.RetryForbidden)
	})

	t.Run("读取影响行数失败按未知错误处理", func(t *testing.T) {
		rowsErr := errors.New("rows affected failed")
		repo := NewMySQLRepo(&faultyDBTX{
			execFn: func(string, ...any) (sql.Result, error) {
				return fakeResult{rowsAffectedErr: rowsErr}, nil
			},
		})
		err := repo.UpdateEventGroupState(ctx, group, mt)
		assertFault(t, err, rowsErr, config.RetryUnknown)
	})
}

// TestMySQLRepoAddNewEventResultAnomalies 验证 AddNewEvent 各个分支在
// SQL 执行成功但返回特殊结果（唯一键冲突、业务拒绝、后续语句失败）时的错误分类。
func TestMySQLRepoAddNewEventResultAnomalies(t *testing.T) {
	ctx := context.Background()
	mt := &MockTime{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	unknownErr := errors.New("boom")
	duplicateErr := &mysql.MySQLError{Number: 1062}
	deadlockErr := &mysql.MySQLError{Number: 1213}

	tests := []struct {
		name      string
		db        *faultyDBTX
		ev        event.Event
		wantErr   error
		wantRetry config.RetryAbility
	}{
		{
			name: "插入事件唯一键冲突",
			db: &faultyDBTX{
				getErr:  sql.ErrNoRows,
				execErr: duplicateErr,
			},
			ev:        newAddEventTestEvent(false, 1),
			wantErr:   ErrConflict,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "插入事件死锁",
			db: &faultyDBTX{
				getErr:  sql.ErrNoRows,
				execErr: deadlockErr,
			},
			ev:        newAddEventTestEvent(false, 1),
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "新组写入组状态唯一键冲突",
			db: &faultyDBTX{
				getErr: sql.ErrNoRows,
				execFn: failOnExec("INSERT INTO group_state", duplicateErr),
			},
			ev:        newAddEventTestEvent(false, 1),
			wantErr:   ErrConflict,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "新组写入组状态其他错误被归为不可用",
			db: &faultyDBTX{
				getErr: sql.ErrNoRows,
				execFn: failOnExec("INSERT INTO group_state", unknownErr),
			},
			ev:        newAddEventTestEvent(false, 1),
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "已截止组收到重复结束事件",
			db: groupStateDB(EventGroupStateDB{
				QueueID: 1, GroupName: "group", State: state.Pending.String(),
				End: true, EndSeq: 3,
			}, nil),
			ev:        newAddEventTestEvent(true, 2),
			wantErr:   event_group.ErrDuplicateEndEvent,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "已截止组事件序号超过结束序号",
			db: groupStateDB(EventGroupStateDB{
				QueueID: 1, GroupName: "group", State: state.Pending.String(),
				End: true, EndSeq: 2,
			}, nil),
			ev:        newAddEventTestEvent(false, 3),
			wantErr:   event_group.ErrEventSeqExceedsEnd,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "已截止组更新计数失败",
			db: groupStateDB(EventGroupStateDB{
				QueueID: 1, GroupName: "group", State: state.Pending.String(),
				End: true, EndSeq: 3,
			}, failOnExec("UPDATE group_state", unknownErr)),
			ev:        newAddEventTestEvent(false, 2),
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "未截止组写入普通事件更新计数失败",
			db: groupStateDB(EventGroupStateDB{
				QueueID: 1, GroupName: "group", State: state.Pending.String(),
			}, failOnExec("UPDATE group_state", unknownErr)),
			ev:        newAddEventTestEvent(false, 1),
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "首个结束事件删除超界事件失败",
			db: groupStateDB(EventGroupStateDB{
				QueueID: 1, GroupName: "group", State: state.Pending.String(),
			}, failOnExec("DELETE FROM event", unknownErr)),
			ev:        newAddEventTestEvent(true, 3),
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "首个结束事件更新边界失败",
			db: groupStateDB(EventGroupStateDB{
				QueueID: 1, GroupName: "group", State: state.Pending.String(),
			}, failOnExec("UPDATE group_state", unknownErr)),
			ev:        newAddEventTestEvent(true, 3),
			wantErr:   ErrUnavailable,
			wantRetry: config.RetryAllowed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := NewMySQLRepo(tt.db)
			err := repo.AddNewEvent(ctx, tt.ev, mt)
			assertFault(t, err, tt.wantErr, tt.wantRetry)
		})
	}
}

// TestMySQLRepoUnreachedTimeoutScanResultAnomalies 验证缺口超时扫描在
// 没有候选、候选被跳过、候选查询失败、加载中途失败时的行为。
func TestMySQLRepoUnreachedTimeoutScanResultAnomalies(t *testing.T) {
	ctx := context.Background()
	mt := &MockTime{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	unknownErr := errors.New("boom")

	unreachedCandidates := func(dest any, query string, _ ...any) error {
		if strings.Contains(query, "SELECT DISTINCT") {
			fillCandidates(dest, "a", "b")
		}
		return nil
	}

	t.Run("没有候选时返回 ErrEmpty", func(t *testing.T) {
		repo := NewMySQLRepo(&faultyDBTX{})
		groups, err := repo.GetEventGroupsWhichUnreachedTimeout(ctx, mt)
		if groups != nil {
			t.Errorf("不应返回候选，实际 %+v", groups)
		}
		assertFault(t, err, ErrEmpty, config.RetryAllowed)
	})

	t.Run("候选组已收齐被跳过且没有其他候选", func(t *testing.T) {
		repo := NewMySQLRepo(&faultyDBTX{
			selectFn: unreachedCandidates,
			getErr:   sql.ErrNoRows,
		})
		groups, err := repo.GetEventGroupsWhichUnreachedTimeout(ctx, mt)
		if groups != nil {
			t.Errorf("不应返回候选，实际 %+v", groups)
		}
		assertFault(t, err, ErrEmpty, config.RetryAllowed)
	})

	t.Run("候选组状态查询遇到未知错误", func(t *testing.T) {
		repo := NewMySQLRepo(&faultyDBTX{
			selectFn: unreachedCandidates,
			getErr:   unknownErr,
		})
		groups, err := repo.GetEventGroupsWhichUnreachedTimeout(ctx, mt)
		if groups != nil {
			t.Errorf("不应返回候选，实际 %+v", groups)
		}
		assertFault(t, err, unknownErr, config.RetryUnknown)
	})

	t.Run("加载第二个候选失败时不返回部分结果", func(t *testing.T) {
		eventSelects := 0
		repo := NewMySQLRepo(&faultyDBTX{
			selectFn: func(dest any, query string, _ ...any) error {
				if strings.Contains(query, "SELECT DISTINCT") {
					fillCandidates(dest, "a", "b")
					return nil
				}
				eventSelects++
				if eventSelects == 2 {
					return unknownErr
				}
				return nil
			},
			getFn: fillGroupState(EventGroupStateDB{
				QueueID: 1, GroupName: "a", State: state.Pending.String(),
			}),
		})
		groups, err := repo.GetEventGroupsWhichUnreachedTimeout(ctx, mt)
		if groups != nil {
			t.Errorf("失败时不应返回部分候选，实际 %+v", groups)
		}
		assertFault(t, err, unknownErr, config.RetryUnknown)
	})
}

// TestMySQLRepoPendingAndProcessingTimeoutScanResultAnomalies 验证 Pending / Processing
// 超时扫描在没有候选和加载中途失败时的行为。
func TestMySQLRepoPendingAndProcessingScanResultAnomalies(t *testing.T) {
	ctx := context.Background()
	mt := &MockTime{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	unknownErr := errors.New("boom")

	scans := []struct {
		name  string
		state state.State
		call  func(repo *MySQLRepo) ([]event_group.EventGroup, error)
	}{
		{
			name:  "PendingTimeout",
			state: state.Pending,
			call: func(repo *MySQLRepo) ([]event_group.EventGroup, error) {
				return repo.GetEventGroupsWhichPendingTimeout(ctx, mt, time.Minute)
			},
		},
		{
			name:  "ProcessingTimeout",
			state: state.Processing,
			call: func(repo *MySQLRepo) ([]event_group.EventGroup, error) {
				return repo.GetEventGroupsWhichProcessingTimeout(ctx, mt, time.Minute)
			},
		},
	}

	for _, scan := range scans {
		t.Run(scan.name+" 没有候选时返回 ErrEmpty", func(t *testing.T) {
			repo := NewMySQLRepo(&faultyDBTX{})
			groups, err := scan.call(repo)
			if groups != nil {
				t.Errorf("不应返回候选，实际 %+v", groups)
			}
			assertFault(t, err, ErrEmpty, config.RetryAllowed)
		})

		t.Run(scan.name+" 加载第二个候选失败时不返回部分结果", func(t *testing.T) {
			eventSelects := 0
			repo := NewMySQLRepo(&faultyDBTX{
				selectFn: func(dest any, query string, _ ...any) error {
					if strings.Contains(query, "FROM group_state") {
						*(dest.(*[]EventGroupStateDB)) = []EventGroupStateDB{
							{QueueID: 1, GroupName: "a", State: scan.state.String()},
							{QueueID: 1, GroupName: "b", State: scan.state.String()},
						}
						return nil
					}
					eventSelects++
					if eventSelects == 2 {
						return unknownErr
					}
					return nil
				},
			})
			groups, err := scan.call(repo)
			if groups != nil {
				t.Errorf("失败时不应返回部分候选，实际 %+v", groups)
			}
			assertFault(t, err, unknownErr, config.RetryUnknown)
		})
	}
}
