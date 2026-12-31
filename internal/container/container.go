package container

import (
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/SumengQAQ/light-mq/internal/api"
	"github.com/SumengQAQ/light-mq/internal/app"
	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/infra/logging"
	"github.com/SumengQAQ/light-mq/internal/infra/primary_key"
	"github.com/SumengQAQ/light-mq/internal/infra/repository"
)

func GetRepositoryAndTransactionManager(
	env config.Env,
	dbCfg config.DatabaseConfig,
) (port.Repository, port.TransactionManager, error) {
	switch env {
	case config.TEST, config.DEV:
		return repository.NewMemoryRepo(), &repository.MemoryTransactionManager{}, nil
	case config.PROD:
		tx, err := repository.NewMySQLTransactionManager(dbCfg)
		if err != nil {
			return nil, nil, err
		}
		return repository.NewMySQLRepo(tx.DB()), tx, nil
	default:
		return nil, nil, fmt.Errorf("invalid env: %v", env)
	}
}

type systemTime struct{}

var _ port.Time = systemTime{}

func (systemTime) Now() time.Time        { return time.Now() }
func (systemTime) Sleep(d time.Duration) { time.Sleep(d) }

type Container struct {
	Config config.Config
	Env    config.Env

	Logger *slog.Logger
	Repo   port.Repository
	Tx     port.TransactionManager
	Time   port.Time
	PK     port.RetrievePrimaryKey
}

func New(cfg config.Config, env config.Env) (*Container, error) {
	repo, tx, err := GetRepositoryAndTransactionManager(env, cfg.Database)
	if err != nil {
		return nil, err
	}

	return &Container{
		Config: cfg,
		Env:    env,
		Logger: logging.New(
			config.Level(strings.ToUpper(cfg.Logging.Level)),
			config.Format(cfg.Logging.Format),
		),
		Repo: repo,
		Tx:   tx,
		Time: systemTime{},
		PK:   &primary_key.UUID{},
	}, nil
}

func (c *Container) Close() error {
	if closer, ok := c.Tx.(interface{ Close() error }); ok {
		return closer.Close()
	}
	return nil
}

func (c *Container) NewInitializeService(gateways ...port.ConsumerGateway) *app.InitializeService {
	return new(app.NewInitializeService(gateways...))
}

func (c *Container) NewSubmitService() *app.SubmitService {
	return new(app.NewSubmitService(
		c.Repo,
		c.Tx,
		c.Time,
		c.Config.Server.QueueNum,
		c.Logger,
		time.Duration(c.Config.Timeout.Unreached),
		c.PK,
	))
}

func (c *Container) NewDistributeService(
	handlerSubscriptions []subscription.HandlerSubscription,
) *app.DistributeService {
	return new(app.NewDistributeService(
		c.Repo,
		c.Tx,
		c.Time,
		c.Config.Server.QueueNum,
		time.Duration(c.Config.Timeout.ScanInterval),
		c.Logger,
		handlerSubscriptions,
	))
}

func (c *Container) NewApplyResultService() *app.ApplyResultService {
	return new(app.NewApplyResultService(
		c.Repo,
		c.Tx,
		c.Time,
		c.Config.Server.MaxRetry,
		c.Logger,
	))
}

func (c *Container) NewTimeoutService() *app.TimeoutService {
	return new(app.NewTimeoutService(
		c.Repo,
		c.Tx,
		c.Time,
		time.Duration(c.Config.Timeout.ScanInterval),
		time.Duration(c.Config.Timeout.Pending),
		time.Duration(c.Config.Timeout.Processing),
		c.Config.Server.MaxRetry,
		c.Logger,
	))
}

func (c *Container) NewRouter(
	submitService *app.SubmitService,
	applyResultService *app.ApplyResultService,
) api.Router {
	return api.NewRouter(submitService, applyResultService)
}
