package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/fault"
	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/pingcap/failpoint"
)

func wrapDBError(op string, err error) error {
	if err == nil {
		return nil
	}

	// 查不到
	if errors.Is(err, sql.ErrNoRows) {
		return fault.OpError{Op: op, Err: ErrNotFound, Retry: config.RetryForbidden}
	}

	// 调用方取消/超时，不应重试
	if errors.Is(err, context.Canceled) {
		return fault.OpError{Op: op, Err: err, Retry: config.RetryForbidden}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fault.OpError{Op: op, Err: ErrTimeout, Retry: config.RetryAllowed}
	}

	// MySQL 错误号统一分类
	if mysqlErr, ok := errors.AsType[*mysql.MySQLError](err); ok {
		switch mysqlErr.Number {
		case 1213, 1205: // 死锁、锁等待超时：整个事务重试
			return fault.OpError{Op: op, Err: ErrUnavailable, Retry: config.RetryAllowed}
		case 1062: // 唯一键冲突
			return fault.OpError{Op: op, Err: ErrConflict, Retry: config.RetryForbidden}
		case 1406, 1264, 1048, 1364, 1064: // 数据太长、越界、缺值、语法错：代码/数据问题
			return fault.OpError{Op: op, Err: ErrUnavailable, Retry: config.RetryForbidden}
		}
	}

	// 连接断开类
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) {
		return fault.OpError{Op: op, Err: ErrUnavailable, Retry: config.RetryAllowed}
	}

	// 没见过的错误默认不重试，避免把代码 bug 重试成 3 次日志
	return fault.OpError{Op: op, Err: err, Retry: config.RetryUnknown}
}

type DBTX interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	GetContext(ctx context.Context, dest any, query string, args ...any) error
	SelectContext(ctx context.Context, dest any, query string, args ...any) error
	QueryRowxContext(ctx context.Context, query string, args ...any) *sqlx.Row
	NamedExecContext(ctx context.Context, query string, arg interface{}) (sql.Result, error)
}

type MySQLRepo struct {
	db DBTX
}

func NewMySQLRepo(db DBTX) *MySQLRepo { return &MySQLRepo{db: db} }

func (m MySQLRepo) WithTx(tx *sqlx.Tx) *MySQLRepo { return &MySQLRepo{db: tx} }

var _ port.Repository = (*MySQLRepo)(nil)
var _ port.TransactionManager = (*MySQLTransactionManager)(nil)

func isMySQLDuplicate(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}

func (m MySQLRepo) FindClaimableGroupID(
	ctx context.Context,
	queueID types.QueueID,
) ([]event_group_id.EventGroupID, error) {
	var eventGroupStateDBs []EventGroupStateDB
	err := m.db.SelectContext(ctx, &eventGroupStateDBs,
		`SELECT queue_id, group_name
				FROM group_state 
				WHERE (state = ? OR state = ?) AND queue_id = ? AND `+`end`+` = TRUE AND amount = end_seq`,
		state.Pending.String(), state.Failed.String(), queueID)
	if err != nil {
		return nil, wrapDBError("FindClaimableGroupID", err)
	}
	// 返回值直接改成EventGroupID,省去一次数据库查询
	eventGroupIDs := make([]event_group_id.EventGroupID, 0, len(eventGroupStateDBs))
	for _, eventGroupStateDB := range eventGroupStateDBs {
		eventGroupIDs = append(eventGroupIDs, event_group_id.EventGroupID{
			QueueID:   eventGroupStateDB.QueueID,
			GroupName: eventGroupStateDB.GroupName,
		})
	}
	if len(eventGroupIDs) == 0 {
		return nil, fault.OpError{
			Op:    "FindClaimableGroupID",
			Err:   ErrEmpty,
			Retry: config.RetryAllowed,
		}
	}
	return eventGroupIDs, nil
}

func (m MySQLRepo) AddNewEvent(
	ctx context.Context,
	event event.Event,
	timeAbstract port.Time,
) error {
	const Op = "MySQLRepo.AddNewEvent"
	now := timeAbstract.Now()

	// 1. 先锁住已有的组状态行；查不到说明是新组
	var stateDB EventGroupStateDB
	err := m.db.GetContext(ctx, &stateDB, `
		SELECT queue_id, group_name, amount, state, retry, `+"`end`"+`, end_seq, update_at
		FROM group_state
		WHERE queue_id = ? AND group_name = ?
		FOR UPDATE`,
		event.QueueID, event.GroupName,
	)
	groupExists := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return wrapDBError(Op, err)
	}

	// 写 event 表的小函数，避免每个分支都重复写 INSERT
	insertEvent := func() error {
		_, err := m.db.ExecContext(ctx, `
			INSERT INTO event (event_id, queue_id, group_name, seq, `+"`end`"+`, payload)
			VALUES (?, ?, ?, ?, ?, ?)`,
			event.EventID, event.QueueID, event.GroupName,
			event.Seq, event.End, event.Payload,
		)
		return err
	}

	// 2. 尝试插入，唯一键冲突统一交给 wrapDBError 归类为 ErrConflict
	err = insertEvent()
	if err != nil {
		return wrapDBError(Op, err)
	}

	failpoint.Inject("add_event_after_insert", func() error {
		return fault.OpError{
			Op:    "failpoint.add_event_after_insert",
			Err:   ErrConflict,
			Retry: config.RetryForbidden,
		}
	})

	// 3. 情况 A：新组
	if !groupExists {
		endSeq := 0
		if event.End {
			endSeq = event.Seq
		}
		_, err := m.db.ExecContext(ctx, `
			INSERT INTO group_state
				(queue_id, group_name, amount, state, retry, `+"`end`"+`, end_seq, update_at)
			VALUES (?, ?, 1, ?, 0, ?, ?, ?)`,
			event.QueueID, event.GroupName, state.Pending.String(),
			event.End, endSeq, now,
		)
		if err != nil {
			if isMySQLDuplicate(err) {
				return fault.OpError{
					Op:    Op,
					Err:   ErrConflict,
					Retry: config.RetryForbidden,
				}
			}
			return fault.OpError{
				Op:    Op,
				Err:   ErrUnavailable,
				Retry: config.RetryAllowed,
			}
		}
		failpoint.Inject("add_event_after_insert_group_state", func() error {
			return fault.OpError{
				Op:    "failpoint.add_event_after_insert_group_state",
				Err:   ErrUnavailable,
				Retry: config.RetryAllowed,
			}
		})
		return nil
	}

	// 4. 情况 B：组已截止
	if stateDB.End {
		if event.End {
			return fault.OpError{
				Op:    Op,
				Err:   event_group.ErrDuplicateEndEvent,
				Retry: config.RetryForbidden,
			}
		}
		if event.Seq > stateDB.EndSeq {
			return fault.OpError{
				Op:    Op,
				Err:   event_group.ErrEventSeqExceedsEnd,
				Retry: config.RetryForbidden,
			}
		}
		_, err := m.db.ExecContext(ctx, `
			UPDATE group_state
			SET amount = amount + 1, update_at = ?
			WHERE queue_id = ? AND group_name = ?`,
			now, event.QueueID, event.GroupName,
		)
		if err != nil {
			return fault.OpError{
				Op:    Op,
				Err:   ErrUnavailable,
				Retry: config.RetryAllowed,
			}
		}
		failpoint.Inject("add_event_after_update_amount", func() error {
			return fault.OpError{
				Op:    "failpoint.add_event_after_update_amount",
				Err:   ErrUnavailable,
				Retry: config.RetryAllowed,
			}
		})
		return nil
	}

	// 5. 情况 C：组未截止，新事件是普通事件
	if !event.End {
		_, err := m.db.ExecContext(ctx, `
			UPDATE group_state
			SET amount = amount + 1, update_at = ?
			WHERE queue_id = ? AND group_name = ?`,
			now, event.QueueID, event.GroupName,
		)
		if err != nil {
			return fault.OpError{
				Op:    Op,
				Err:   ErrUnavailable,
				Retry: config.RetryAllowed,
			}
		}
		failpoint.Inject("add_event_after_update_amount", func() error {
			return fault.OpError{
				Op:    "failpoint.add_event_after_update_amount",
				Err:   ErrUnavailable,
				Retry: config.RetryAllowed,
			}
		})
		return nil
	}

	// 6. 情况 D：组未截止，新事件是首个截止事件
	result, err := m.db.ExecContext(ctx, `
		DELETE FROM event
		WHERE queue_id = ? AND group_name = ? AND seq > ?`,
		event.QueueID, event.GroupName, event.Seq,
	)
	if err != nil {
		return fault.OpError{
			Op:    Op,
			Err:   ErrUnavailable,
			Retry: config.RetryAllowed,
		}
	}
	deleted, _ := result.RowsAffected()
	failpoint.Inject("add_event_after_delete_exceeded", func() error {
		return fault.OpError{
			Op:    "failpoint.add_event_after_delete_exceeded",
			Err:   ErrUnavailable,
			Retry: config.RetryAllowed,
		}
	})
	_, err = m.db.ExecContext(ctx, `
		UPDATE group_state
		SET amount = amount + 1 - ?, `+"`end`"+` = TRUE, end_seq = ?, update_at = ?
		WHERE queue_id = ? AND group_name = ?`,
		deleted, event.Seq, now, event.QueueID, event.GroupName,
	)
	if err != nil {
		return fault.OpError{
			Op:    Op,
			Err:   ErrUnavailable,
			Retry: config.RetryAllowed,
		}
	}
	failpoint.Inject("add_event_after_update_end", func() error {
		return fault.OpError{
			Op:    "failpoint.add_event_after_update_end",
			Err:   ErrUnavailable,
			Retry: config.RetryAllowed,
		}
	})
	return nil
}

func (m MySQLRepo) UpdateEventGroupState(
	ctx context.Context,
	eventGroup event_group.EventGroup,
	timeAbstract port.Time,
) error {
	const Op = "MySQLRepo.UpdateEventGroupState"
	result, err := m.db.ExecContext(ctx,
		`UPDATE group_state
				SET amount = ?, state = ?, retry = ?, `+"`end`"+` = ?, end_seq = ?, update_at = ?
				WHERE queue_id = ? AND group_name = ?`,
		len(eventGroup.Events), eventGroup.State.String(), eventGroup.Retry,
		eventGroup.IsEnd(), eventGroup.GetEndSeq(), timeAbstract.Now(),
		eventGroup.QueueID, eventGroup.GroupName,
	)
	if err != nil {
		return wrapDBError(Op, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return wrapDBError(Op, err)
	}
	if affected == 0 {
		return fault.OpError{Op: Op, Err: ErrNotFound, Retry: config.RetryForbidden}
	}

	failpoint.Inject("update_event_group_state_after_update", func() error {
		return fault.OpError{
			Op:    "failpoint.update_event_group_state_after_update",
			Err:   ErrUnavailable,
			Retry: config.RetryAllowed,
		}
	})

	return nil
}

func (m MySQLRepo) GetEventGroup(
	ctx context.Context,
	eventGroupID event_group_id.EventGroupID,
) (event_group.EventGroup, error) {
	const Op = "MySQLRepo.GetEventGroup"
	var eventGroupStateDB EventGroupStateDB
	err := m.db.GetContext(ctx, &eventGroupStateDB, `
		SELECT queue_id, group_name, amount, state, retry, `+"`end`"+`, end_seq, update_at
		FROM group_state
		WHERE queue_id = ? AND group_name = ?
		FOR UPDATE`,
		eventGroupID.QueueID, eventGroupID.GroupName,
	)
	if err != nil {
		return event_group.EventGroup{}, wrapDBError(Op, err)
	}

	eventGroup, err := m.loadEventGroup(ctx, eventGroupStateDB, Op)
	if err != nil {
		return event_group.EventGroup{}, err
	}
	return eventGroup, nil
}

func (m MySQLRepo) GetEventGroupWithoutTerminal(
	ctx context.Context,
	eventGroupID event_group_id.EventGroupID,
) (event_group.EventGroup, error) {
	const Op = "MySQLRepo.GetEventGroupWithoutTerminal"
	var eventGroupStateDB EventGroupStateDB
	err := m.db.GetContext(ctx, &eventGroupStateDB, `
		SELECT queue_id, group_name, amount, state, retry, `+"`end`"+`, end_seq, update_at
		FROM group_state
		WHERE queue_id = ? AND group_name = ? AND state NOT IN (?, ?)
		FOR UPDATE`,
		eventGroupID.QueueID, eventGroupID.GroupName, state.Success.String(), state.Dead.String(),
	)
	if err != nil {
		return event_group.EventGroup{}, wrapDBError(Op, err)
	}

	eventGroup, err := m.loadEventGroup(ctx, eventGroupStateDB, Op)
	if err != nil {
		return event_group.EventGroup{}, err
	}
	return eventGroup, nil
}

func (m MySQLRepo) EnableEventTimer(
	ctx context.Context,
	eventGroupID event_group_id.EventGroupID,
	timeAbstract port.Time,
	leSeq int,
	timeout time.Duration,
) error {
	const Op = "MySQLRepo.EnableEventTimer"
	now := timeAbstract.Now()
	eventTimeoutDBs := make([]EventTimeoutDB, 0, leSeq)
	for i := 1; i < leSeq; i++ {
		eventTimeoutDBs = append(eventTimeoutDBs, EventTimeoutDB{
			QueueID:   eventGroupID.QueueID,
			GroupName: eventGroupID.GroupName,
			Seq:       i,
			Timeout:   now.Add(timeout),
		})
	}
	if len(eventTimeoutDBs) > 0 {
		query := `INSERT IGNORE INTO event_timeout (queue_id, group_name, seq, timeout)
       			VALUES (:queue_id, :group_name, :seq, :timeout)`
		_, err := m.db.NamedExecContext(ctx, query, eventTimeoutDBs)
		if err != nil {
			return wrapDBError(Op, err)
		}
		failpoint.Inject("enable_event_timer_after_insert_gaps", func() error {
			return fault.OpError{
				Op:    "failpoint.enable_event_timer_after_insert_gaps",
				Err:   ErrUnavailable,
				Retry: config.RetryAllowed,
			}
		})
	}

	_, err := m.db.ExecContext(ctx,
		`INSERT INTO event_timeout (queue_id, group_name, seq, timeout)
				VALUES (?, ?, ?, ?)
				ON DUPLICATE KEY UPDATE
				timeout = VALUES(timeout)`,
		eventGroupID.QueueID, eventGroupID.GroupName, leSeq, config.Permanent,
	)
	if err != nil {
		return wrapDBError(Op, err)
	}
	failpoint.Inject("enable_event_timer_after_upsert", func() error {
		return fault.OpError{
			Op:    "failpoint.enable_event_timer_after_upsert",
			Err:   ErrUnavailable,
			Retry: config.RetryAllowed,
		}
	})
	return nil
}

func (m MySQLRepo) loadEventGroup(
	ctx context.Context,
	stateDB EventGroupStateDB,
	op string,
) (event_group.EventGroup, error) {
	var eventDBs []EventDB
	err := m.db.SelectContext(ctx, &eventDBs, `
		SELECT event_id, queue_id, group_name, seq, `+"`end`"+`, payload
		FROM event
		WHERE queue_id = ? AND group_name = ?
		ORDER BY seq`,
		stateDB.QueueID, stateDB.GroupName,
	)
	if err != nil {
		return event_group.EventGroup{}, wrapDBError(op, err)
	}
	return assembleEventGroup(eventDBs, stateDB), nil
}

func (m MySQLRepo) GetEventGroupsWhichUnreachedTimeout(
	ctx context.Context,
	timeAbstract port.Time,
) ([]event_group.EventGroup, error) {
	const Op = "MySQLRepo.GetEventGroupsWhichUnreachedTimeout"
	now := timeAbstract.Now()

	var candidates []struct {
		QueueID   types.QueueID   `db:"queue_id"`
		GroupName types.GroupName `db:"group_name"`
	}
	err := m.db.SelectContext(ctx, &candidates, `
		SELECT DISTINCT queue_id, group_name
		FROM event_timeout
		WHERE timeout <> ? AND timeout <= ?`,
		config.Permanent, now,
	)
	if err != nil {
		return nil, wrapDBError(Op, err)
	}

	var groups []event_group.EventGroup
	for _, c := range candidates {
		var stateDB EventGroupStateDB
		err := m.db.GetContext(ctx, &stateDB, `
			SELECT queue_id, group_name, amount, state, retry, `+"`end`"+`, end_seq, update_at
			FROM group_state
			WHERE queue_id = ? AND group_name = ?
			  AND state = ?
			  AND (`+"`end`"+` = FALSE OR amount <> end_seq)
			FOR UPDATE`,
			c.QueueID, c.GroupName, state.Pending.String(),
		)
		if errors.Is(err, sql.ErrNoRows) {
			continue // 已经收齐/被领取/终态，不是候选了
		}
		if err != nil {
			return nil, wrapDBError(Op, err)
		}

		eventGroup, err := m.loadEventGroup(ctx, stateDB, Op)
		if err != nil {
			return nil, err
		}

		groups = append(groups, eventGroup)
	}

	if len(groups) == 0 {
		return nil, fault.OpError{
			Op:    Op,
			Err:   ErrEmpty,
			Retry: config.RetryAllowed,
		}
	}
	return groups, nil
}

func (m MySQLRepo) GetEventGroupsWhichPendingTimeout(
	ctx context.Context,
	timeAbstract port.Time,
	timeout time.Duration,
) ([]event_group.EventGroup, error) {
	const Op = "MySQLRepo.GetEventGroupsWhichPendingTimeout"
	cutoff := timeAbstract.Now().Add(-timeout)

	var stateDBs []EventGroupStateDB
	err := m.db.SelectContext(ctx, &stateDBs, `
		SELECT queue_id, group_name, amount, state, retry, `+"`end`"+`, end_seq, update_at
		FROM group_state
		WHERE state = ?
		  AND (`+"`end`"+` = FALSE OR amount <> end_seq)
		  AND update_at <= ?`,
		state.Pending.String(), cutoff,
	)
	if err != nil {
		return nil, wrapDBError(Op, err)
	}

	groups := make([]event_group.EventGroup, 0, len(stateDBs))
	for _, stateDB := range stateDBs {
		g, err := m.loadEventGroup(ctx, stateDB, Op)
		if err != nil {
			return nil, err
		}
		groups = append(groups, g)
	}

	if len(groups) == 0 {
		return nil, fault.OpError{
			Op:    Op,
			Err:   ErrEmpty,
			Retry: config.RetryAllowed,
		}
	}
	return groups, nil
}

func (m MySQLRepo) GetEventGroupsWhichProcessingTimeout(
	ctx context.Context,
	timeAbstract port.Time,
	timeout time.Duration,
) ([]event_group.EventGroup, error) {
	const Op = "MySQLRepo.GetEventGroupsWhichProcessingTimeout"
	cutoff := timeAbstract.Now().Add(-timeout)

	var stateDBs []EventGroupStateDB
	err := m.db.SelectContext(ctx, &stateDBs, `
		SELECT queue_id, group_name, amount, state, retry, `+"`end`"+`, end_seq, update_at
		FROM group_state
		WHERE state = ? AND update_at <= ?`,
		state.Processing.String(), cutoff,
	)
	if err != nil {
		return nil, wrapDBError(Op, err)
	}

	groups := make([]event_group.EventGroup, 0, len(stateDBs))
	for _, stateDB := range stateDBs {
		g, err := m.loadEventGroup(ctx, stateDB, Op)
		if err != nil {
			return nil, err
		}
		groups = append(groups, g)
	}

	if len(groups) == 0 {
		return nil, fault.OpError{
			Op:    Op,
			Err:   ErrEmpty,
			Retry: config.RetryAllowed,
		}
	}
	return groups, nil
}

func (m MySQLRepo) CleanUpTimeoutTable(
	ctx context.Context,
	eventGroupID event_group_id.EventGroupID,
	gtSeq int,
) error {
	const Op = "MySQLRepo.CleanUpTimeoutTable"
	_, err := m.db.ExecContext(ctx, `
		DELETE FROM event_timeout
		WHERE queue_id = ? AND group_name = ? AND seq > ?`,
		eventGroupID.QueueID, eventGroupID.GroupName, gtSeq,
	)
	if err != nil {
		return wrapDBError(Op, err)
	}
	return nil
}

// MySQLTransactionManager 多种数据库实现可以共用，所以 repo 也作为参数传入
type MySQLTransactionManager struct {
	db *sqlx.DB
}

func NewMySQLTransactionManager(cfg config.DatabaseConfig) (*MySQLTransactionManager, error) {
	db, err := sqlx.Open(cfg.Driver, cfg.DSN)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(time.Duration(cfg.ConnMaxLifetime))
	db.SetConnMaxIdleTime(time.Duration(cfg.ConnMaxIdleTime))

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.ConnectTimeout))
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}

	return &MySQLTransactionManager{db: db}, nil
}

func (m *MySQLTransactionManager) Close() error {
	if m.db == nil {
		return nil
	}
	return m.db.Close()
}

func (m *MySQLTransactionManager) DB() *sqlx.DB {
	return m.db
}

func (m *MySQLTransactionManager) WithinTransaction(
	ctx context.Context,
	repo port.Repository,
	fn func(ctx context.Context, repo port.Repository) error,
) error {
	tx, err := m.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}

	defer tx.Rollback()

	mysqlRepo, ok := repo.(*MySQLRepo)
	if !ok {
		return fmt.Errorf("需要 *MySQLRepo，实际 %T", repo)
	}

	if err := fn(ctx, mysqlRepo.WithTx(tx)); err != nil {
		return err
	}

	return tx.Commit()
}
