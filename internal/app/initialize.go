package app

import (
	"context"
	"fmt"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

type InitializeService struct {
	consumerGateways []port.ConsumerGateway
}

func NewInitializeService(consumerGateways ...port.ConsumerGateway) InitializeService {
	return InitializeService{consumerGateways: consumerGateways}
}

func (s *InitializeService) Initialize(ctx context.Context) ([]subscription.HandlerSubscription, error) {
	const Op = "InitializeService.Initialize"

	var subscriptions []subscription.HandlerSubscription
	for _, gateway := range s.consumerGateways {
		subs, err := gateway.GetSubscriptions(ctx)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", Op, err)
		}
		subscriptions = append(subscriptions, subs...)
	}
	return subscriptions, nil
}
