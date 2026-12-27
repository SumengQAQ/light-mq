package app

import (
	"context"
	"errors"
	"testing"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
)

type fakeConsumerGateway struct {
	subscriptions []subscription.HandlerSubscription
	err           error
}

func (f fakeConsumerGateway) GetSubscriptions(ctx context.Context) ([]subscription.HandlerSubscription, error) {
	return f.subscriptions, f.err
}

func TestInitializeServiceInitialize(t *testing.T) {
	subscriptions := []subscription.HandlerSubscription{
		{HandlerURL: "http://handler-a"},
		{HandlerURL: "http://handler-b"},
	}

	t.Run("正常返回订阅", func(t *testing.T) {
		svc := NewInitializeService(fakeConsumerGateway{subscriptions: subscriptions})

		got, err := svc.Initialize(context.Background())
		if err != nil {
			t.Fatalf("期望没有错误，实际 %v", err)
		}
		if len(got) != len(subscriptions) {
			t.Fatalf("期望 %d 条，实际 %d 条", len(subscriptions), len(got))
		}
	})

	t.Run("网关报错", func(t *testing.T) {
		errGateway := errors.New("gateway failed")
		svc := NewInitializeService(fakeConsumerGateway{err: errGateway})

		_, err := svc.Initialize(context.Background())
		if !errors.Is(err, errGateway) {
			t.Fatalf("期望 %v，实际 %v", errGateway, err)
		}
	})

	t.Run("重复的 HandlerURL", func(t *testing.T) {
		dup := []subscription.HandlerSubscription{
			{HandlerURL: "http://handler-a"},
			{HandlerURL: "http://handler-a"},
		}
		svc := NewInitializeService(fakeConsumerGateway{subscriptions: dup})

		_, err := svc.Initialize(context.Background())
		if !errors.Is(err, ErrDuplicateHandlerURL) {
			t.Fatalf("期望 ErrDuplicateHandlerURL，实际 %v", err)
		}
	})
}
