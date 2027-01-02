package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/fault"
	"github.com/SumengQAQ/light-mq/internal/infra"
)

type TimeoutService struct {
	repo              port.Repository
	txManager         port.TransactionManager
	timeAbstract      port.Time
	scanInterval      time.Duration
	pendingTimeout    time.Duration
	processingTimeout time.Duration
	maxRetry          int
	logger            *slog.Logger
}

func NewTimeoutService(
	repo port.Repository,
	txManager port.TransactionManager,
	timeAbstract port.Time,
	scanInterval time.Duration,
	pendingTimeout time.Duration,
	processingTimeout time.Duration,
	maxRetry int,
	logger *slog.Logger,
) TimeoutService {
	return TimeoutService{
		repo:              repo,
		txManager:         txManager,
		timeAbstract:      timeAbstract,
		scanInterval:      scanInterval,
		pendingTimeout:    pendingTimeout,
		processingTimeout: processingTimeout,
		maxRetry:          maxRetry,
		logger:            logger,
	}
}

func (t TimeoutService) HandleUnreachedTimeout(ctx context.Context) (err error) {
	ticker := time.NewTicker(t.scanInterval)
	defer ticker.Stop()
	defer func() {
		if err != nil {
			err = fmt.Errorf("TimeoutService.HandleUnreachedTimeout: %w", err)
		}
	}()

	singleTransaction := func(ctx context.Context, repo port.Repository, eventGroup event_group.EventGroup) error {
		eventGroup, err := repo.GetEventGroup(ctx, eventGroup.EventGroupID)
		if err != nil {
			return err
		}
		eventGroup, err = eventGroup.UnreachedTimeout()
		if err != nil {
			return err
		}
		if err := repo.UpdateEventGroupState(ctx, eventGroup, t.timeAbstract); err != nil {
			return err
		}
		return repo.CleanUpTimeoutTable(ctx, eventGroup.EventGroupID, 0)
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
			eventGroups, err := t.repo.GetEventGroupsWhichUnreachedTimeout(ctx, t.timeAbstract)

			if err != nil {
				if errors.Is(err, infra.ErrEmpty) {
					continue
				}
				if isRetryable(err) {
					t.logger.WarnContext(
						ctx,
						"failed to find unreached timeout event group, will retry",
						"operation", "handle unreached timeout event group",
						"error", err,
					)
					continue
				}

				return err
			}

			for _, eventGroup := range eventGroups {
				err := t.txManager.WithinTransaction(
					ctx,
					t.repo,
					func(ctx context.Context, repo port.Repository) error {
						return singleTransaction(ctx, repo, eventGroup)
					},
				)

				if err != nil {
					if isRetryable(err) {
						t.logger.WarnContext(
							ctx,
							"failed to find unreached timeout event group, will retry",
							"event_group_id", eventGroup.EventGroupID,
							"operation", "handle unreached timeout event group",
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

func (t TimeoutService) HandlePendingTimeout(ctx context.Context) (err error) {
	ticker := time.NewTicker(t.scanInterval)
	defer ticker.Stop()
	defer func() {
		if err != nil {
			err = fmt.Errorf("TimeoutService.HandlePendingTimeout: %w", err)
		}
	}()

	singleTransaction := func(ctx context.Context, repo port.Repository, eventGroup event_group.EventGroup) error {
		eventGroup, err := repo.GetEventGroup(ctx, eventGroup.EventGroupID)
		if err != nil {
			return err
		}
		eventGroup, err = eventGroup.PendingTimeout()
		if err != nil {
			return err
		}
		if err := repo.UpdateEventGroupState(ctx, eventGroup, t.timeAbstract); err != nil {
			return err
		}
		return repo.CleanUpTimeoutTable(ctx, eventGroup.EventGroupID, 0)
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
			eventGroups, err := t.repo.GetEventGroupsWhichPendingTimeout(ctx, t.timeAbstract, t.pendingTimeout)

			if err != nil {
				if errors.Is(err, infra.ErrEmpty) {
					continue
				}
				if isRetryable(err) {
					t.logger.WarnContext(
						ctx,
						"failed to find pending timeout event group, will retry",
						"operation", "handle pending timeout event group",
						"error", err,
					)
					continue
				}

				return err
			}

			for _, eventGroup := range eventGroups {
				err := t.txManager.WithinTransaction(
					ctx,
					t.repo,
					func(ctx context.Context, repo port.Repository) error {
						return singleTransaction(ctx, repo, eventGroup)
					},
				)

				if err != nil {
					if isRetryable(err) {
						t.logger.WarnContext(
							ctx,
							"failed to find pending timeout event group, will retry",
							"event_group_id", eventGroup.EventGroupID,
							"operation", "handle pending timeout event group",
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

func (t TimeoutService) HandleProcessingTimeout(ctx context.Context) (err error) {
	ticker := time.NewTicker(t.scanInterval)
	defer ticker.Stop()
	defer func() {
		if err != nil {
			err = fmt.Errorf("TimeoutService.HandleProcessingTimeout: %w", err)
		}
	}()

	singleTransaction := func(ctx context.Context, repo port.Repository, eventGroup event_group.EventGroup) error {
		eventGroup, err := repo.GetEventGroup(ctx, eventGroup.EventGroupID)
		if err != nil {
			return err
		}
		eventGroup, err = eventGroup.ProcessingTimeout(t.maxRetry)
		if err != nil {
			return err
		}
		if eventGroup.IsTerminal() {
			if err := repo.CleanUpTimeoutTable(ctx, eventGroup.EventGroupID, 0); err != nil {
				return err
			}
		}
		return repo.UpdateEventGroupState(ctx, eventGroup, t.timeAbstract)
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
			eventGroups, err := t.repo.GetEventGroupsWhichProcessingTimeout(ctx, t.timeAbstract, t.processingTimeout)

			if err != nil {
				if errors.Is(err, infra.ErrEmpty) {
					continue
				}
				if isRetryable(err) {
					t.logger.WarnContext(
						ctx,
						"failed to find processing timeout event group, will retry",
						"operation", "handle processing timeout event group",
						"error", err,
					)
					continue
				}

				return err
			}

			for _, eventGroup := range eventGroups {
				err := t.txManager.WithinTransaction(
					ctx,
					t.repo,
					func(ctx context.Context, repo port.Repository) error {
						return singleTransaction(ctx, repo, eventGroup)
					},
				)

				if err != nil {
					if isRetryable(err) {
						t.logger.WarnContext(
							ctx,
							"failed to find processing timeout event group, will retry",
							"event_group_id", eventGroup.EventGroupID,
							"operation", "handle processing timeout event group",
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
