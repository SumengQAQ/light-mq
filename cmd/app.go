package cmd

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/SumengQAQ/light-mq/internal/api"
	"github.com/SumengQAQ/light-mq/internal/app"
	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/container"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

// App 是装配好的中间件：应用服务、路由和相关依赖都在这里。
//
// cmd 不是入口，不提供 main；examples 建好自己的 ConsumerGateway 后调用这里的
// New / Start / Run。本地消费者和远程消费者的订阅网关可以同时传给 Start。
type App struct {
	Container *container.Container

	DistributeService  *app.DistributeService
	ApplyResultService *app.ApplyResultService
	TimeoutService     *app.TimeoutService

	SubmitService *app.SubmitService
	Router        api.Router
}

// New 用 container 建好不依赖消费者的部分。
func New(cfg config.Config, env config.Env) (*App, error) {
	c, err := container.New(cfg, env)
	if err != nil {
		return nil, err
	}

	return &App{
		Container:          c,
		ApplyResultService: c.NewApplyResultService(),
		TimeoutService:     c.NewTimeoutService(),
	}, nil
}

// Start 从传入的 ConsumerGateway 收集订阅并装配 SubmitService、DistributeService 和 Router。
//
// 本地订阅和远程订阅都只是一个 HandlerSubscription，可以同时传入多个网关。
// 本地和远程发事件都落到 SubmitService.AddEvent；本地消费者回写结果也直接
// 调用 ApplyResultService.HandleResult。DistributeService 依赖订阅列表，所以
// 只能在收集完订阅之后创建。
func (a *App) Start(
	ctx context.Context,
	gateways ...port.ConsumerGateway,
) error {
	initializeService := a.Container.NewInitializeService(gateways...)

	subscriptions, err := initializeService.Initialize(ctx)
	if err != nil {
		return err
	}

	a.SubmitService = a.Container.NewSubmitService()
	a.DistributeService = a.Container.NewDistributeService(subscriptions)
	a.Router = a.Container.NewRouter(a.SubmitService, a.ApplyResultService)
	return nil
}

// Run 启动 HTTP 服务和后台循环，阻塞到 ctx 结束。
func (a *App) Run(ctx context.Context, addr string) error {
	logger := a.Container.Logger

	go func() {
		if err := a.DistributeService.ScanAndDistribute(ctx); err != nil {
			logger.Error("scan and distribute stopped", "error", err)
		}
	}()
	go func() {
		if err := a.TimeoutService.HandleUnreachedTimeout(ctx); err != nil {
			logger.Error("handle unreached timeout stopped", "error", err)
		}
	}()
	go func() {
		if err := a.TimeoutService.HandlePendingTimeout(ctx); err != nil {
			logger.Error("handle pending timeout stopped", "error", err)
		}
	}()
	go func() {
		if err := a.TimeoutService.HandleProcessingTimeout(ctx); err != nil {
			logger.Error("handle processing timeout stopped", "error", err)
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", a.Router.AddEvent)
	mux.HandleFunc("POST /results", a.Router.HandleResult)

	serverCfg := a.Container.Config.Server
	handler := api.Protect(
		mux,
		serverCfg.APIToken,
		serverCfg.MaxRequestBodyBytes,
	)

	server := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: time.Duration(serverCfg.ReadHeaderTimeout),
		ReadTimeout:       time.Duration(serverCfg.ReadTimeout),
		WriteTimeout:      time.Duration(serverCfg.WriteTimeout),
		IdleTimeout:       time.Duration(serverCfg.IdleTimeout),
	}
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "error", err)
		}
	}()
	logger.Info("http server listening", "addr", addr)

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		time.Duration(serverCfg.ShutdownTimeout),
	)
	defer cancel()
	return server.Shutdown(shutdownCtx)
}

func (a *App) Close() error {
	return a.Container.Close()
}
