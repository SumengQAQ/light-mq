package event_group_id

import "github.com/SumengQAQ/light-mq/internal/domain/module/value/types"

type EventGroupID struct {
	QueueID   types.QueueID
	GroupName types.GroupName
}
