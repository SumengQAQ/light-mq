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
	"github.com/SumengQAQ/light-mq/examples/internal/sample"
	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/infra/gateway"
)

func main() {
	configPath := flag.String("config", "internal/config/config.toml", "config file path")
	addr := flag.String("addr", "127.0.0.1:8080", "http listen address")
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

	consumer := localconsumer.New(application.ApplyResultService)
	subscriptions := gateway.NewLocalSubscriptions([]port.Consumer{consumer})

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
	remote := gateway.NewRemoteClient(http.DefaultClient, "http://"+*addr, time.Duration(cfg.Gateway.RequestTimeout), cfg.Gateway.MaxResponseBytes)

	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "example_http_local"}
	if _, err := remote.AddEvent(ctx, id, 1, true, []byte("hello")); err != nil {
		slog.Error("submit event failed", "error", err)
	} else {
		slog.Info("event submitted", "group", id.GroupName)
	}

	sample.WaitSuccess(ctx, application, id)
	<-ctx.Done()
}
