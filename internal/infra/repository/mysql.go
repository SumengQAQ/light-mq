package repository

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

type DBTX interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	GetContext(ctx context.Context, dest any, query string, args ...any) error
	SelectContext(ctx context.Context, dest any, query string, args ...any) error
	QueryRowxContext(ctx context.Context, query string, args ...any) *sqlx.Row
}

type MySQLRepo struct {
	db DBTX
}

func NewMySQLRepo(db DBTX) *MySQLRepo { return &MySQLRepo{db: db} }

func (m MySQLRepo) WithTx(tx *sqlx.Tx) *MySQLRepo { return &MySQLRepo{db: tx} }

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

func (m *MySQLTransactionManager) ObtainDatabaseConnection() *sql.DB {
	return m.db.DB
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
