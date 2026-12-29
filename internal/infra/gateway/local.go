package gateway

import (
	"context"
	"fmt"
	"time"

	"github.com/SumengQAQ/light-mq/internal/app"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

type LocalSubscriptions struct {
	consumers []port.Consumer
}

func NewLocalSubscriptions(consumers []port.Consumer) LocalSubscriptions {
	return LocalSubscriptions{consumers: consumers}
}

func (g LocalSubscriptions) GetSubscriptions(ctx context.Context) ([]subscription.HandlerSubscription, error) {
	var res []subscription.HandlerSubscription

	for _, consumer := range g.consumers {
		res = append(
			res,
			consumer.Subscription()...,
		)
	}

	return res, nil
}

type LocalResultReporter struct {
	svc *app.ApplyResultService
}

func NewLocalResultReporter(svc *app.ApplyResultService) LocalResultReporter {
	return LocalResultReporter{svc: svc}
}

func (r LocalResultReporter) Report(ctx context.Context, res result.Result) (state.State, error) {
	return r.svc.HandleResult(ctx, res)
}

// NewLocalEventSubmitter 返回本地接收事件的组件：直接写事件、维护计时表。
//
// 本地调用方直接调用它；Router 收到 POST /events 时也调用它。
func NewLocalEventSubmitter(
	repo port.Repository,
	txManager port.TransactionManager,
	timeAbstract port.Time,
	unreachedTimeout time.Duration,
	retrievePrimaryKey port.RetrievePrimaryKey,
) port.EventSubmitter {
	return func(
		ctx context.Context,
		eventGroupID event_group_id.EventGroupID,
		seq int,
		end bool,
		payload []byte,
	) (eventID types.EventID, err error) {
		defer func() {
			if err != nil {
				err = fmt.Errorf("AddEvent: %w", err)
			}
		}()

		newEvent, err := event.NewEvent(retrievePrimaryKey.Get(), eventGroupID, seq, end, payload)
		if err != nil {
			return "", err
		}

		if err = txManager.WithinTransaction(
			ctx,
			repo,
			func(ctx context.Context, repo port.Repository) error {
				if err := repo.AddNewEvent(ctx, newEvent, timeAbstract); err != nil {
					return err
				}
				// WARN 说实在的，这里还是可能会出现一个比截止序号大的事件导致整租超时的可能
				// 这里没有完全消除这种微小的竞态条件，但是发生这种情况是使用者的问题
				if err := repo.EnableEventTimer(
					ctx,
					eventGroupID,
					timeAbstract,
					seq,
					unreachedTimeout,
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

		return newEvent.EventID, nil
	}
}
