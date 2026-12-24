package app

import (
	"context"
	"errors"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/identifier"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

type EventService struct {
	repo         port.Repository
	timeAbstract port.Time
	txManager    port.TransactionManager
	// config    EventConfig
}

func (s *EventService) AddEvent(
	ctx context.Context,
	messageID types.MessageID,
	identifier identifier.Identifier,
	seq int,
	end bool,
	payload []byte,
	unreachedTimeout time.Duration,
) error {
	newEvent, err := event.NewEvent(messageID, identifier, seq, end, payload)
	if err != nil {
		// TODO 应用服务层的错误还没有写好
		return err
	}

	if err := s.txManager.WithinTransaction(
		ctx,
		s.repo,
		func(ctx context.Context, repo port.Repository) error {
			var err error
			err = repo.AddNewEvent(ctx, newEvent, s.timeAbstract)
			if err != nil {
				return err
			}
			// WARN 说实在的，这里还是可能会出现一个比截止序号大的事件导致整租超时的可能
			// 这里没有完全消除这种微小的竞态条件，但是发生这种情况是使用者的问题
			err = repo.EnableEventTimer(

				ctx,
				identifier,
				s.timeAbstract,
				seq,
				unreachedTimeout,
			)
			if err != nil {
				return err
			}
			if end {
				err = repo.CleanUpTimeoutTable(ctx, identifier, seq)
			}
			return err
		},
	); err != nil {
		switch {
		// 除了这两个错误（可能还有别的，目前没考虑到）以外，其余的错误都是不可重试的
		case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
			return EventServiceError{
				retryAble: true,
				Msg:       err.Error(),
				Err:       err,
			}
		default:
			return EventServiceError{
				retryAble: false,
				Msg:       err.Error(),
				Err:       err,
			}
		}
	}

	return nil
}
