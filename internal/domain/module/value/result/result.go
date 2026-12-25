package result

import "github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"

type Result struct {
	event_group_id.EventGroupID
	Success bool
}
