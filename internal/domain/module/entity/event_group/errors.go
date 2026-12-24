package event_group

import (
	"fmt"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/identifier"
)

type ErrNoEventsInGroup struct{ identifier.Identifier }

func (n ErrNoEventsInGroup) Error() string {
	return fmt.Sprintf("there is no events in event group, identifier: %v", n.Identifier)
}
