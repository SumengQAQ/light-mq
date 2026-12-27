package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

type SubmitService struct {
	repo         port.Repository
	txManager    port.TransactionManager
	timeAbstract port.Time
	queueNum     int
	scanInterval time.Duration
	logger       *slog.Logger
}

func NewSubmitService(
	repo port.Repository,
	txManager port.TransactionManager,
	timeAbstract port.Time,
	queueNum int,
	scanInterval time.Duration,
	logger *slog.Logger,
) SubmitService {
	return SubmitService{
		repo:         repo,
		txManager:    txManager,
		timeAbstract: timeAbstract,
		queueNum:     queueNum,
		scanInterval: scanInterval,
		logger:       logger,
	}
}

func (e SubmitService) AddEvent(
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

	return e.txManager.WithinTransaction(
		ctx,
		e.repo,
		func(ctx context.Context, repo port.Repository) error {
			var err error
			err = repo.AddNewEvent(ctx, newEvent, e.timeAbstract)
			if err != nil {
				return err
			}
			// WARN 说实在的，这里还是可能会出现一个比截止序号大的事件导致整租超时的可能
			// 这里没有完全消除这种微小的竞态条件，但是发生这种情况是使用者的问题
			err = repo.EnableEventTimer(
				ctx,
				identifier,
				e.timeAbstract,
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

func (e SubmitService) Scan(ctx context.Context) error {
	scanCtx, cancel := context.WithCancel(ctx)
	errChan := make(chan error, e.queueNum)

	defer cancel()

	var wg sync.WaitGroup

	for i := 1; i <= e.queueNum; i++ {
		queueID := types.QueueID(i)

		wg.Add(1)

		go func() {
			defer wg.Done()

			err := e.scan(scanCtx, queueID)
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

func (e SubmitService) scan(
	ctx context.Context,
	queueID types.QueueID,
) (err error) {
	ticker := time.NewTicker(e.scanInterval)
	defer ticker.Stop()
	defer func() {
		if err != nil {
			err = fmt.Errorf("SubmitService.scan: %w", err)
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
		return repo.UpdateEventGroupState(ctx, eventGroup, e.timeAbstract)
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
			eventGroups, err := e.repo.FindClaimableGroup(
				ctx,
				queueID,
			)

			if err != nil {
				if isRetryable(err) {
					e.logger.WarnContext(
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
				err := e.txManager.WithinTransaction(
					ctx,
					e.repo,
					func(ctx context.Context, repo port.Repository) error {
						return singleTransaction(ctx, repo, eventGroup)
					},
				)

				if err != nil {
					if isRetryable(err) {
						// 当前事件组失败，事务已经回滚
						// 继续尝试下一个事件组
						e.logger.WarnContext(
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
