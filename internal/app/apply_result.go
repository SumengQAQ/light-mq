package app

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

type ApplyResultService struct {
	repo         port.Repository
	txManager    port.TransactionManager
	timeAbstract port.Time
	maxRetry     int
	logger       *slog.Logger
}

func NewApplyResultService(
	repo port.Repository,
	txManager port.TransactionManager,
	timeAbstract port.Time,
	maxRetry int,
	logger *slog.Logger,
) ApplyResultService {
	return ApplyResultService{
		repo:         repo,
		txManager:    txManager,
		timeAbstract: timeAbstract,
		maxRetry:     maxRetry,
		logger:       logger,
	}
}

func (a ApplyResultService) HandleResult(ctx context.Context, result result.Result) (err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("ApplyResultService.HandleResult: %w", err)
		}
	}()

	return a.txManager.WithinTransaction(
		ctx,
		a.repo,
		func(ctx context.Context, repo port.Repository) error {
			eventGroup, err := a.repo.GetEventGroupWithoutTerminal(ctx, result.EventGroupID)
			if err != nil {
				return err
			}
			eventGroup, err = eventGroup.ApplyResult(result.Success, a.maxRetry)
			if err != nil {
				return err
			}
			return a.repo.UpdateEventGroupState(ctx, eventGroup, a.timeAbstract)
		},
	)
}
