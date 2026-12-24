package app

import (
	"context"
	"errors"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain"
)

type EventService struct {
	repo         domain.Repository
	timeAbstract domain.Time
	txManager    domain.TransactionManager
	// config    EventConfig
}

func (s *EventService) AddEvent(
	ctx context.Context,
	messageID domain.MessageID,
	eventGroupIdentifier domain.EventGroupIdentifier,
	seq int,
	end bool,
	payload []byte,
	unreachedTimeout time.Duration,
) error {
	event := domain.Event{
		MessageID:            messageID,
		EventGroupIdentifier: eventGroupIdentifier,
		Seq:                  seq,
		End:                  end,
		Payload:              payload,
	}
	if err := s.txManager.WithinTransaction(
		ctx,
		s.repo,
		func(ctx context.Context, repo domain.Repository) error {
			var err error
			err = repo.AddNewEvent(ctx, event, s.timeAbstract)
			if err != nil {
				return err
			}
			// WARN 说实在的，这里还是可能会出现一个比截止序号大的事件导致整租超时的可能
			// 这里没有完全消除这种微小的竞态条件，但是发生这种情况是使用者的问题
			err = repo.EnableEventTimer(
				ctx,
				eventGroupIdentifier,
				s.timeAbstract,
				seq,
				unreachedTimeout,
			)
			if err != nil {
				return err
			}
			if end {
				err = repo.CleanUpTimeoutTable(ctx, eventGroupIdentifier, seq)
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
