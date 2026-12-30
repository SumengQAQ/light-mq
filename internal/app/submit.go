package app

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

type SubmitService struct {
	repo         port.Repository
	txManager    port.TransactionManager
	timeAbstract port.Time
	// queueNum 用来在应用服务入口直接挡掉不在此范围内的队列。
	queueNum           int
	logger             *slog.Logger
	unreachedTimeout   time.Duration
	retrievePrimaryKey port.RetrievePrimaryKey
}

func NewSubmitService(
	repo port.Repository,
	txManager port.TransactionManager,
	timeAbstract port.Time,
	queueNum int,
	logger *slog.Logger,
	unreachedTimeout time.Duration,
	retrievePrimaryKey port.RetrievePrimaryKey,
) SubmitService {
	return SubmitService{
		repo:               repo,
		txManager:          txManager,
		timeAbstract:       timeAbstract,
		queueNum:           queueNum,
		logger:             logger,
		unreachedTimeout:   unreachedTimeout,
		retrievePrimaryKey: retrievePrimaryKey,
	}
}

// AddEvent 接收一条事件：建事件、在同一个事务里写事件并维护计时表。
func (s SubmitService) AddEvent(
	ctx context.Context,
	eventGroupID event_group_id.EventGroupID,
	seq int,
	end bool,
	payload []byte,
) (eventID types.EventID, err error) {
	defer func() {
		if err != nil {
			s.logger.WarnContext(ctx,
				"add event failed",
				"queue_id", eventGroupID.QueueID,
				"group_name", eventGroupID.GroupName,
				"seq", seq,
				"end", end,
				"error", err,
			)
			err = fmt.Errorf("AddEvent: %w", err)
		}
	}()

	if eventGroupID.QueueID <= 0 || int(eventGroupID.QueueID) > s.queueNum {
		return "", fault.OpError{
			Op:    "SubmitService.AddEvent",
			Err:   ErrQueueOutOfRange,
			Retry: config.RetryForbidden,
		}
	}

	newEvent, err := event.NewEvent(s.retrievePrimaryKey.Get(), eventGroupID, seq, end, payload)
	if err != nil {
		return "", err
	}

	if err = s.txManager.WithinTransaction(
		ctx,
		s.repo,
		func(ctx context.Context, repo port.Repository) error {
			if err := repo.AddNewEvent(ctx, newEvent, s.timeAbstract); err != nil {
				return err
			}
			// WARN 说实在的，这里还是可能会出现一个比截止序号大的事件导致整组超时的可能
			// 这里没有完全消除这种微小的竞态条件，但是发生这种情况是使用者的问题
			if err := repo.EnableEventTimer(
				ctx,
				eventGroupID,
				s.timeAbstract,
				seq,
				s.unreachedTimeout,
			); err != nil {
				return err
			}
			if end {
				return repo.CleanUpTimeoutTable(ctx, eventGroupID, seq)
			}
			return nil
		},
	); err != nil {
		return "", err
	}

	s.logger.InfoContext(ctx,
		"event added",
		"event_id", newEvent.EventID,
		"queue_id", eventGroupID.QueueID,
		"group_name", eventGroupID.GroupName,
		"seq", seq,
		"end", end,
	)

	return newEvent.EventID, nil
}
