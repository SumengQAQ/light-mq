package app

import (
	"context"
	"fmt"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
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
	eventID types.EventID,
	identifier event_group_id.EventGroupID,
	seq int,
	end bool,
	payload []byte,
	unreachedTimeout time.Duration,
) (err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("AddEvent: %w", err)
		}
	}()

	newEvent, err := event.NewEvent(eventID, identifier, seq, end, payload)
	if err != nil {
		return err
	}

	return s.txManager.WithinTransaction(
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
	)
}
