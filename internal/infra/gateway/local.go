package gateway

import (
	"context"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

type LocalConsumerGateway struct {
	Consumers []port.Consumer
}

func (g *LocalConsumerGateway) GetSubscriptions(ctx context.Context) ([]subscription.HandlerSubscription, error) {
	var result []subscription.HandlerSubscription

	for _, consumer := range g.Consumers {
		result = append(
			result,
			consumer.Subscription()...,
		)
	}

	return result, nil
}
