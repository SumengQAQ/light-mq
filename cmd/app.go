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
// cmd 不是入口，不提供 main；examples 里的 local / remote 各自建好
// 自己的 ConsumerGateway（以及 ResultReporter）后调用这里的 New / Start / Run。
type App struct {
	Container *container.Container

	ApplyResultService *app.ApplyResultService
	TimeoutService     *app.TimeoutService
	Reporter           port.ResultReporter
	Submitter          port.EventSubmitter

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

// Start 用注入的 ConsumerGateway 收集订阅、注入 ResultReporter 和
// EventSubmitter，并装配 SubmitService 和 Router。
//
// Router 的 POST /events 固定使用本地的 AddEvent 组件
// 注入的 submitter 是给调用方发事件用的（本地直接调用或远程 HTTP 都可）。
func (a *App) Start(
	ctx context.Context,
	gateway port.ConsumerGateway,
	reporter port.ResultReporter,
	submitter port.EventSubmitter,
) error {
	initializeService := a.Container.NewInitializeService(gateway)

	subscriptions, err := initializeService.Initialize(ctx)
	if err != nil {
		return err
	}

	a.Reporter = reporter
	a.Submitter = submitter
	a.SubmitService = a.Container.NewSubmitService(subscriptions)
	a.Router = a.Container.NewRouter(a.ApplyResultService)
	return nil
}

// Run 启动 HTTP 服务和后台循环，阻塞到 ctx 结束。
func (a *App) Run(ctx context.Context, addr string) error {
	logger := a.Container.Logger

	go func() {
		if err := a.SubmitService.ScanAndSubmit(ctx); err != nil {
			logger.Error("scan and submit stopped", "error", err)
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

	server := &http.Server{Addr: addr, Handler: mux}
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "error", err)
		}
	}()
	logger.Info("http server listening", "addr", addr)

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return server.Shutdown(shutdownCtx)
}

func (a *App) Close() error {
	return a.Container.Close()
}
