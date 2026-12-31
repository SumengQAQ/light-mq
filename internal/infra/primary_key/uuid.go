package primary_key

import (
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/google/uuid"
)

type UUID struct{}

var _ port.RetrievePrimaryKey = UUID{}

func (UUID) Get() types.EventID {
	idV7, err := uuid.NewV7()
	if err != nil {
		panic(err)
	}
	return types.EventID(idV7.String())
}
