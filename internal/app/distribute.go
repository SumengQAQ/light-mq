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
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/fault"
	"github.com/SumengQAQ/light-mq/internal/infra"
)

type DistributeService struct {
	repo                 port.Repository
	txManager            port.TransactionManager
	timeAbstract         port.Time
	queueNum             int
	scanInterval         time.Duration
	logger               *slog.Logger
	handlerSubscriptions []subscription.HandlerSubscription
}

func NewDistributeService(
	repo port.Repository,
	txManager port.TransactionManager,
	timeAbstract port.Time,
	queueNum int,
	scanInterval time.Duration,
	logger *slog.Logger,
	handlerSubscriptions []subscription.HandlerSubscription,
) DistributeService {
	return DistributeService{
		repo:                 repo,
		txManager:            txManager,
		timeAbstract:         timeAbstract,
		queueNum:             queueNum,
		scanInterval:         scanInterval,
		logger:               logger,
		handlerSubscriptions: handlerSubscriptions,
	}
}

func (d DistributeService) ScanAndDistribute(ctx context.Context) error {
	scanCtx, cancel := context.WithCancel(ctx)
	errChan := make(chan error, d.queueNum)

	defer cancel()

	var wg sync.WaitGroup

	for i := 1; i <= d.queueNum; i++ {
		queueID := types.QueueID(i)

		wg.Add(1)

		go func() {
			defer wg.Done()

			err := d.scanAndDistribute(scanCtx, queueID)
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

func (d DistributeService) scanAndDistribute(ctx context.Context, queueID types.QueueID) (err error) {
	ticker := time.NewTicker(d.scanInterval)
	defer ticker.Stop()
	defer func() {
		if err != nil {
			err = fmt.Errorf("DistributeService.scanAndDistribute: %w", err)
		}
	}()

	singleTransaction := func(ctx context.Context, repo port.Repository, eventGroupID event_group_id.EventGroupID) error {
		eventGroup, err := repo.GetEventGroup(ctx, eventGroupID)
		if err != nil {
			return err
		}
		eventGroup, err = eventGroup.MarkProcessing()
		if err != nil {
			return err
		}
		if err := d.distribute(ctx, eventGroup); err != nil {
			return err
		}
		return repo.UpdateEventGroupState(ctx, eventGroup, d.timeAbstract)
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
			eventGroupIDs, err := d.repo.FindClaimableGroupID(
				ctx,
				queueID,
			)

			if err != nil {
				if errors.Is(err, infra.ErrEmpty) {
					continue
				}
				if isRetryable(err) {
					d.logger.WarnContext(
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

			for _, eventGroupID := range eventGroupIDs {
				err := d.txManager.WithinTransaction(
					ctx,
					d.repo,
					func(ctx context.Context, repo port.Repository) error {
						return singleTransaction(ctx, repo, eventGroupID)
					},
				)

				if err != nil {
					if isRetryable(err) {
						// 当前事件组失败，事务已经回滚
						// 继续尝试下一个事件组
						d.logger.WarnContext(
							ctx,
							"failed to claim event group, will retry",
							"event_group_id", eventGroupID,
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

func (d DistributeService) distribute(ctx context.Context, eventGroup event_group.EventGroup) error {
	sendFunc, err := eventGroup.GetClaim(d.handlerSubscriptions)
	if err != nil {
		return err
	}
	data, err := json.Marshal(eventGroup)
	if err != nil {
		return fault.OpError{
			Op:    "DistributeService.distribute",
			Err:   err,
			Retry: config.RetryForbidden,
		}
	}
	return sendFunc(ctx, data)
}
