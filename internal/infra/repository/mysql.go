package repository

import (
	"context"
	"database/sql"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

type MySQLRepo struct{}

func NewMySQLRepo() *MySQLRepo {
	return &MySQLRepo{}
}

var _ port.Repository = (*MySQLRepo)(nil)

func (m MySQLRepo) FindClaimableGroup(ctx context.Context, queueID types.QueueID) ([]event_group.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) AddNewEvent(ctx context.Context, event event.Event, timeAbstract port.Time) error {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) UpdateEventGroupState(ctx context.Context, eventGroup event_group.EventGroup, timeAbstract port.Time) error {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) GetEventGroup(ctx context.Context, identifier event_group_id.EventGroupID) (event_group.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) GetEventGroupWithoutTerminal(ctx context.Context, identifier event_group_id.EventGroupID) (event_group.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) EnableEventTimer(ctx context.Context, identifier event_group_id.EventGroupID, timeAbstract port.Time, leSeq int, timeout time.Duration) error {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) GetEventGroupsWhichUnreachedTimeout(ctx context.Context, timeAbstract port.Time) ([]event_group.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) GetEventGroupsWhichPendingTimeout(ctx context.Context, timeAbstract port.Time, timeout time.Duration) ([]event_group.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) GetEventGroupsWhichProcessingTimeout(ctx context.Context, timeAbstract port.Time, timeout time.Duration) ([]event_group.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) CleanUpTimeoutTable(ctx context.Context, identifier event_group_id.EventGroupID, gtSeq int) error {
	// TODO implement me
	panic("implement me")
}

// MySQLTransactionManager 多种数据库实现可以共用，所以 repo 也作为参数传入
type MySQLTransactionManager struct {
	db *sql.DB
}

func (m MySQLTransactionManager) ObtainDatabaseConnection() *sql.DB {
	return m.db
}

func (m MySQLTransactionManager) WithinTransaction(
	ctx context.Context,
	repo port.Repository,
	fn func(ctx context.Context, repo port.Repository) error,
) error {
	tx, err := m.ObtainDatabaseConnection().BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	defer tx.Rollback()

	if err := fn(ctx, repo); err != nil {
		return err
	}

	return tx.Commit()
}
