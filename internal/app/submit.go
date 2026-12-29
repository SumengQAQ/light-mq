package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

type SubmitService struct {
	repo                 port.Repository
	txManager            port.TransactionManager
	timeAbstract         port.Time
	queueNum             int
	scanInterval         time.Duration
	logger               *slog.Logger
	unreachedTimeout     time.Duration
	handlerSubscriptions []subscription.HandlerSubscription
	retrievePrimaryKey   port.RetrievePrimaryKey
}

func NewSubmitService(
	repo port.Repository,
	txManager port.TransactionManager,
	timeAbstract port.Time,
	queueNum int,
	scanInterval time.Duration,
	logger *slog.Logger,
	unreachedTimeout time.Duration,
	handlerSubscriptions []subscription.HandlerSubscription,
	retrievePrimaryKey port.RetrievePrimaryKey,
) SubmitService {
	return SubmitService{
		repo:                 repo,
		txManager:            txManager,
		timeAbstract:         timeAbstract,
		queueNum:             queueNum,
		scanInterval:         scanInterval,
		logger:               logger,
		unreachedTimeout:     unreachedTimeout,
		handlerSubscriptions: handlerSubscriptions,
		retrievePrimaryKey:   retrievePrimaryKey,
	}
}

func (s SubmitService) AddEvent(
	ctx context.Context,
	eventGroupID event_group_id.EventGroupID,
	seq int,
	end bool,
	payload []byte,
) (newEvent event.Event, err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("AddEvent: %w", err)
		}
	}()

	newEvent, err = event.NewEvent(s.retrievePrimaryKey.Get(), eventGroupID, seq, end, payload)
	if err != nil {
		return event.Event{}, err
	}

	if err = s.txManager.WithinTransaction(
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
				eventGroupID,
				s.timeAbstract,
				seq,
				s.unreachedTimeout,
			)
			if err != nil {
				return err
			}
			if end {
				err = repo.CleanUpTimeoutTable(ctx, eventGroupID, seq)
			}
			return err
		},
	); err != nil {
		return event.Event{}, err
	}

	return newEvent, nil
}

func (s SubmitService) ScanAndSubmit(ctx context.Context) error {
	scanCtx, cancel := context.WithCancel(ctx)
	errChan := make(chan error, s.queueNum)

	defer cancel()

	var wg sync.WaitGroup

	for i := 1; i <= s.queueNum; i++ {
		queueID := types.QueueID(i)

		wg.Add(1)

		go func() {
			defer wg.Done()

			err := s.scanAndSubmit(scanCtx, queueID)
			if err == nil || errors.Is(err, context.Canceled) {
				return
			}
			errChan <- fmt.Errorf("queue %d: %w", queueID, err)
			cancel()
		}()
	}

	wg.Wait()
	close(errChan)

	var errs []error

	for err := range errChan {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

func (s SubmitService) scanAndSubmit(ctx context.Context, queueID types.QueueID) (err error) {
	ticker := time.NewTicker(s.scanInterval)
	defer ticker.Stop()
	defer func() {
		if err != nil {
			err = fmt.Errorf("SubmitService.scanAndSubmit: %w", err)
		}
	}()

	singleTransaction := func(ctx context.Context, repo port.Repository, eventGroup event_group.EventGroup) error {
		eventGroup, err := repo.GetEventGroup(ctx, eventGroup.EventGroupID)
		if err != nil {
			return err
		}
		eventGroup, err = eventGroup.MarkProcessing()
		if err != nil {
			return err
		}
		if err := s.submit(ctx, eventGroup); err != nil {
			return err
		}
		return repo.UpdateEventGroupState(ctx, eventGroup, s.timeAbstract)
	}

	isRetryable := func(err error) bool {
		target, ok := errors.AsType[fault.OpError](err)
		return ok && target.Retry == config.RetryAllowed
	}

	for {
		select {
		case <-ctx.Done():
			return nil

		case <-ticker.C:
			eventGroups, err := s.repo.FindClaimableGroup(
				ctx,
				queueID,
			)

			if err != nil {
				if isRetryable(err) {
					s.logger.WarnContext(
						ctx,
						"failed to find claimable event group, will retry",
						"queue_id", queueID,
						"operation", "find_claimable_group",
						"error", err,
					)
					continue
				}

				return err
			}

			for _, eventGroup := range eventGroups {
				err := s.txManager.WithinTransaction(
					ctx,
					s.repo,
					func(ctx context.Context, repo port.Repository) error {
						return singleTransaction(ctx, repo, eventGroup)
					},
				)

				if err != nil {
					if isRetryable(err) {
						// 当前事件组失败，事务已经回滚
						// 继续尝试下一个事件组
						s.logger.WarnContext(
							ctx,
							"failed to claim event group, will retry",
							"event_group_id", eventGroup.EventGroupID,
							"operation", "get_event_group / mark_processing / update_event_group_state",
							"error", err,
						)
						continue
					}

					return err
				}
			}
		}
	}
}

func (s SubmitService) submit(ctx context.Context, eventGroup event_group.EventGroup) error {
	sendFunc, err := eventGroup.GetClaim(s.handlerSubscriptions)
	if err != nil {
		return err
	}
	data, err := json.Marshal(eventGroup)
	if err != nil {
		return fault.OpError{
			Op:    "SubmitService.submit",
			Err:   err,
			Retry: config.RetryForbidden,
		}
	}
	return sendFunc(ctx, data)
}
