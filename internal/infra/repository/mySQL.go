package repository

import (
	"context"
	"database/sql"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain"
)

type MySQLRepo struct{}

func NewMySQLRepo() *MySQLRepo {
	return &MySQLRepo{}
}

func (m MySQLRepo) FindClaimableGroup(ctx context.Context, queueID domain.QueueID) (domain.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) AddNewEvent(ctx context.Context, event domain.Event, timeAbstract domain.Time) error {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) UpdateEventGroupState(ctx context.Context, eventGroup domain.EventGroup, timeAbstract domain.Time) error {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) GetEventGroup(ctx context.Context, eventGroupIdentifier domain.EventGroupIdentifier) (domain.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) GetEventGroupWithoutTerminal(ctx context.Context, eventGroupIdentifier domain.EventGroupIdentifier) (domain.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) EnableEventTimer(ctx context.Context, eventGroupIdentifier domain.EventGroupIdentifier, timeAbstract domain.Time, leSeq int, timeout time.Duration) error {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) GetEventGroupsWhichUnreachedTimeout(ctx context.Context, timeAbstract domain.Time) ([]domain.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) GetEventGroupsWhichPendingTimeout(ctx context.Context, timeAbstract domain.Time, timeout time.Duration) ([]domain.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) GetEventGroupsWhichProcessingTimeout(ctx context.Context, timeAbstract domain.Time, timeout time.Duration) ([]domain.EventGroup, error) {
	// TODO implement me
	panic("implement me")
}

func (m MySQLRepo) CleanUpTimeoutTable(ctx context.Context, eventGroupIdentifier domain.EventGroupIdentifier, gtSeq int) error {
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
	repo domain.Repository,
	fn func(ctx context.Context, repo domain.Repository) error,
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
