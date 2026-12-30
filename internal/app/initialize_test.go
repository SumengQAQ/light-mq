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
	noopSend := func(ctx context.Context, data []byte) error { return nil }
	subscriptions := []subscription.HandlerSubscription{
		{Send: noopSend},
		{Send: noopSend},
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

	t.Run("可以合并多个网关的订阅", func(t *testing.T) {
		localSubs := []subscription.HandlerSubscription{{Send: noopSend}}
		remoteSubs := []subscription.HandlerSubscription{{Send: noopSend}, {Send: noopSend}}
		svc := NewInitializeService(
			fakeConsumerGateway{subscriptions: localSubs},
			fakeConsumerGateway{subscriptions: remoteSubs},
		)

		got, err := svc.Initialize(context.Background())
		if err != nil {
			t.Fatalf("期望没有错误，实际 %v", err)
		}
		if len(got) != 3 {
			t.Fatalf("期望 3 条，实际 %d 条", len(got))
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
}
