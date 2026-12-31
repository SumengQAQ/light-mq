package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/SumengQAQ/light-mq/cmd"
	"github.com/SumengQAQ/light-mq/examples/internal/localconsumer"
	"github.com/SumengQAQ/light-mq/examples/internal/remoteconsumer"
	"github.com/SumengQAQ/light-mq/examples/internal/sample"
	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/infra/gateway"
)

func main() {
	configPath := flag.String("config", "internal/config/config.toml", "config file path")
	addr := flag.String("addr", "127.0.0.1:8082", "middleware http listen address")
	consumerAddr := flag.String("consumer-addr", "127.0.0.1:9092", "remote consumer http listen address")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		panic(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	application, err := cmd.New(cfg, config.DEV)
	if err != nil {
		panic(err)
	}
	defer application.Close()

	client := http.DefaultClient

	// 远程客户端：既用来从外部 HTTP 发事件，也用来给远程消费者回写结果。
	remote := gateway.NewRemoteClient(client, "http://"+*addr, time.Duration(cfg.Gateway.RequestTimeout), cfg.Gateway.MaxResponseBytes)

	// 本地消费者：订阅 mixed_local_consumer_ 开头的组，直接调用应用服务回写结果。
	localConsumer := localconsumer.NewWithPattern(
		application.ApplyResultService,
		"^mixed_local_consumer_",
	)

	// 远程消费者：订阅 mixed_remote_consumer_ 开头的组，结果 POST /results 回写。
	remoteConsumer := &remoteconsumer.Consumer{
		Addr:          *consumerAddr,
		ResultHandler: remote,
		QueueIDs:      []string{"1"},
		Pattern:       "^mixed_remote_consumer_",
	}
	if err := remoteConsumer.Start(ctx); err != nil {
		panic(err)
	}

	// 本地订阅和远程订阅一起传给 Start。
	localSubscriptions := gateway.NewLocalSubscriptions([]port.Consumer{localConsumer})
	remoteSubscriptions := gateway.NewRemoteSubscriptions(client, []string{"http://" + *consumerAddr}, time.Duration(cfg.Gateway.RequestTimeout), cfg.Gateway.MaxResponseBytes)
	if err := application.Start(ctx, localSubscriptions, remoteSubscriptions); err != nil {
		panic(err)
	}

	go func() {
		if err := application.Run(ctx, *addr); err != nil {
			slog.Error("run failed", "error", err)
		}
	}()
	sample.WaitListening(*addr)

	// 同一个中间件里同时跑四种组合：
	// 本地发事件 → 本地消费者
	// 远程发事件 → 本地消费者
	// 本地发事件 → 远程消费者
	// 远程发事件 → 远程消费者
	groups := []event_group_id.EventGroupID{
		{QueueID: 1, GroupName: "mixed_local_consumer_direct"},
		{QueueID: 1, GroupName: "mixed_local_consumer_http"},
		{QueueID: 1, GroupName: "mixed_remote_consumer_direct"},
		{QueueID: 1, GroupName: "mixed_remote_consumer_http"},
	}

	// 本地发事件：直接调用应用服务
	for _, id := range []event_group_id.EventGroupID{groups[0], groups[2]} {
		if _, err := application.SubmitService.AddEvent(ctx, id, 1, true, []byte("hello")); err != nil {
			slog.Error("local submit event failed", "group", id.GroupName, "error", err)
		} else {
			slog.Info("event submitted (local)", "group", id.GroupName)
		}
	}

	// 远程发事件：RemoteClient 内部 POST /events
	for _, id := range []event_group_id.EventGroupID{groups[1], groups[3]} {
		if _, err := remote.AddEvent(ctx, id, 1, true, []byte("hello")); err != nil {
			slog.Error("remote submit event failed", "group", id.GroupName, "error", err)
		} else {
			slog.Info("event submitted (remote)", "group", id.GroupName)
		}
	}

	for _, id := range groups {
		sample.WaitSuccess(ctx, application, id)
	}
	<-ctx.Done()
}
