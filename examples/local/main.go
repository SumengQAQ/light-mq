package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"syscall"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/container"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/infra/gateway"
)

// LocalConsumer 是一个本地消费者：和中间件在同一个进程里，
// 收到事件组后异步处理，再通过 ResultReporter 把结果回写。
type LocalConsumer struct {
	reporter port.ResultReporter
}

func (c *LocalConsumer) Subscription() []subscription.HandlerSubscription {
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

func (c *LocalConsumer) Send(ctx context.Context, data []byte) error {
	go func() {
		var group event_group.EventGroup
		if err := json.Unmarshal(data, &group); err != nil {
			slog.Error("decode event group failed", "error", err)
			return
		}

		// 模拟业务处理；异步执行，避免在领取事务提交之前就去回写结果
		slog.Info("event group received", "group", group)
		time.Sleep(50 * time.Millisecond)
		slog.Info("event group processed", "group", group)

		if _, err := c.reporter.Report(context.Background(), result.Result{
			EventGroupID: group.EventGroupID,
			Success:      true,
		}); err != nil {
			slog.Error("report result failed", "error", err)
		}
	}()

	return nil
}

func main() {
	cfg := config.Config{
		Server: config.ServerConfig{
			MaxRetry: 3,
			QueueNum: 1,
		},
		Timeout: config.TimeoutConfig{
			Unreached:    config.Duration(5 * time.Second),
			Pending:      config.Duration(10 * time.Second),
			Processing:   config.Duration(10 * time.Second),
			ScanInterval: config.Duration(200 * time.Millisecond),
		},
		Logging: config.LoggingConfig{
			// 😭如果是info的话，一堆warn日志刷屏太烦人了……我想想怎么解决……
			Level:  "error",
			Format: "text",
		},
	}

	c, err := container.New(cfg, config.DEV)
	if err != nil {
		panic(err)
	}
	defer c.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 本地回写：直接调应用服务
	applyResultService := c.NewApplyResultService()
	reporter := gateway.NewLocalResultReporter(applyResultService)

	consumer := &LocalConsumer{reporter: reporter}
	localSubscriptions := gateway.NewLocalSubscriptions([]port.Consumer{consumer})
	initializeService := c.NewInitializeService(localSubscriptions)

	subscriptions, err := initializeService.Initialize(ctx)
	if err != nil {
		c.Logger.Error("initialize subscriptions failed", "error", err)
		os.Exit(1)
	}

	submitService := c.NewSubmitService(subscriptions)
	timeoutService := c.NewTimeoutService()
	router := c.NewRouter(submitService, applyResultService)

	go func() {
		if err := submitService.ScanAndSubmit(ctx); err != nil {
			c.Logger.Error("scan and submit stopped", "error", err)
		}
	}()
	go func() {
		if err := timeoutService.HandleUnreachedTimeout(ctx); err != nil {
			c.Logger.Error("handle unreached timeout stopped", "error", err)
		}
	}()
	go func() {
		if err := timeoutService.HandlePendingTimeout(ctx); err != nil {
			c.Logger.Error("handle pending timeout stopped", "error", err)
		}
	}()
	go func() {
		if err := timeoutService.HandleProcessingTimeout(ctx); err != nil {
			c.Logger.Error("handle processing timeout stopped", "error", err)
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", router.AddEvent)
	mux.HandleFunc("POST /results", router.HandleResult)

	server := &http.Server{Addr: ":8080", Handler: mux}
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			c.Logger.Error("http server failed", "error", err)
		}
	}()
	c.Logger.Info("local example listening on :8080")

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
}
