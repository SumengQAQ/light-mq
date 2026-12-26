package app

import (
	"context"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

type InitializeService struct {
	consumerGateway port.ConsumerGateway
}

func (s *InitializeService) Initialize(ctx context.Context) ([]subscription.HandlerSubscription, error) {
	const Op = "InitializeService.Initialize"
	subscriptions, err := s.consumerGateway.GetSubscriptions(ctx)
	if err != nil {
		return nil, fault.OpError{
			Op:  Op,
			Err: err,
		}
	}

	seen := map[string]struct{}{}
	for _, elem := range subscriptions {
		if _, exist := seen[elem.HandlerURL]; exist {
			return nil, fault.OpError{
				Op:  Op,
				Err: ErrDuplicateHandlerURL,
			}
		}
		seen[elem.HandlerURL] = struct{}{}
	}

	return subscriptions, nil
}
