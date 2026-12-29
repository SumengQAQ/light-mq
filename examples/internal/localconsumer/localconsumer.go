package localconsumer

import (
	"context"
	"encoding/json"
	"log/slog"
	"regexp"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

// Consumer 是一个本地消费者：和中间件在同一个进程里，
// 收到事件组后异步处理，再通过 ResultReporter 把结果回写。
type Consumer struct {
	reporter port.ResultReporter
}

func New(reporter port.ResultReporter) *Consumer {
	return &Consumer{reporter: reporter}
}

func (c *Consumer) Subscription() []subscription.HandlerSubscription {
	return []subscription.HandlerSubscription{
		{
			Rule: subscription.Rule{
				QueueIDs: []types.QueueID{1},
				Regexp:   regexp.MustCompile("example_.+"),
			},
			Send: c.Send,
		},
	}
}

func (c *Consumer) Send(ctx context.Context, data []byte) error {
	go func() {
		var group event_group.EventGroup
		if err := json.Unmarshal(data, &group); err != nil {
			slog.Error("decode event group failed", "error", err)
			return
		}

		// 模拟业务处理；异步执行，避免在领取事务提交之前就去回写结果
		time.Sleep(50 * time.Millisecond)

		if _, err := c.reporter.Report(context.Background(), result.Result{
			EventGroupID: group.EventGroupID,
			Success:      true,
		}); err != nil {
			slog.Error("report result failed", "error", err)
			return
		}

		slog.Info("event group processed", "group", group.EventGroupID.GroupName)
	}()

	return nil
}
