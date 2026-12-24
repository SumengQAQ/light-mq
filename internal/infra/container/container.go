package container

import (
	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/infra/repository"
)

func GetRepositoryAndTransactionManager(env config.Env) (port.Repository, port.TransactionManager) {
	switch env {
	case config.TEST, config.DEV:
		return repository.NewMemoryRepo(), &repository.MemoryTransactionManager{}
	case config.PROD:
		// TODO db *sql.DB 一定要记得写！！！
		return repository.MySQLRepo{}, &repository.MySQLTransactionManager{}
	default:
		panic("invalid env")
	}
}
