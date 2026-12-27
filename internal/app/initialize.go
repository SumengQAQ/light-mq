package app

import (
	"context"
	"fmt"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

type InitializeService struct {
	ConsumerGateway port.ConsumerGateway
}

func (s *InitializeService) Initialize(ctx context.Context) ([]subscription.HandlerSubscription, error) {
	const Op = "InitializeService.Initialize"
	subscriptions, err := s.ConsumerGateway.GetSubscriptions(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", Op, err)
	}

	seen := map[string]struct{}{}
	for _, elem := range subscriptions {
		if _, exist := seen[elem.HandlerURL]; exist {
			return nil, fmt.Errorf("%s: %w", Op, ErrDuplicateHandlerURL)
		}
		seen[elem.HandlerURL] = struct{}{}
	}

	return subscriptions, nil
}
