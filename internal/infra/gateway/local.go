package gateway

import (
	"context"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

type LocalSubscriptions struct {
	consumers []port.Consumer
}

var _ port.ConsumerGateway = LocalSubscriptions{}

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
