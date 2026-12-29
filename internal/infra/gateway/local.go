package gateway

import (
	"context"

	"github.com/SumengQAQ/light-mq/internal/app"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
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
