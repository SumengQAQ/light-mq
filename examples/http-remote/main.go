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
	"github.com/SumengQAQ/light-mq/examples/internal/remoteconsumer"
	"github.com/SumengQAQ/light-mq/examples/internal/sample"
	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/infra/gateway"
)

func main() {
	configPath := flag.String("config", "internal/config/config.toml", "config file path")
	addr := flag.String("addr", "127.0.0.1:8080", "middleware http listen address")
	consumerAddr := flag.String("consumer-addr", "127.0.0.1:9091", "remote consumer http listen address")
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

	// 远程客户端：HandleResult POST /results，AddEvent POST /events
	remote := gateway.NewRemoteClient(client, "http://"+*addr, time.Duration(cfg.Gateway.RequestTimeout), cfg.Gateway.MaxResponseBytes)

	// 模拟远程消费者：起一个 HTTP 服务，提供订阅和接收事件
	consumer := &remoteconsumer.Consumer{Addr: *consumerAddr, ResultHandler: remote}
	if err := consumer.Start(ctx); err != nil {
		panic(err)
	}

	subscriptions := gateway.NewRemoteSubscriptions(client, []string{"http://" + *consumerAddr}, time.Duration(cfg.Gateway.RequestTimeout), cfg.Gateway.MaxResponseBytes)

	if err := application.Start(ctx, subscriptions); err != nil {
		panic(err)
	}

	go func() {
		if err := application.Run(ctx, *addr); err != nil {
			slog.Error("run failed", "error", err)
		}
	}()
	sample.WaitListening(*addr)

	// 远程发事件：HTTP POST /events
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "example_http_remote"}
	if _, err := remote.AddEvent(ctx, id, 1, true, []byte("hello")); err != nil {
		slog.Error("submit event failed", "error", err)
	} else {
		slog.Info("event submitted", "group", id.GroupName)
	}

	sample.WaitSuccess(ctx, application, id)
	<-ctx.Done()
}
