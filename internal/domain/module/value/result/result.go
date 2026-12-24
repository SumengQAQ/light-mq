package result

import "github.com/SumengQAQ/light-mq/internal/domain/module/value/identifier"

type Result struct {
	identifier.Identifier
	Success bool
}
