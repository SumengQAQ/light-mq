package dto

import (
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
)

type SubscriptionDTO struct {
	QueueIDs   []string `json:"queue_ids"`
	Pattern    string   `json:"pattern"`
	HandlerURL string   `json:"handler_url"`
}

type AddEventIn struct {
	QueueID   types.QueueID   `json:"queue_id"`
	GroupName types.GroupName `json:"group_name"`
	Seq       int             `json:"seq"`
	End       bool            `json:"end"`
	Payload   []byte          `json:"payload"`
}

type AddEventOut struct {
	EventID types.EventID `json:"id"`
}

type HandleResultIn struct {
	QueueID   types.QueueID   `json:"queue_id"`
	GroupName types.GroupName `json:"group_name"`
	Success   bool            `json:"success"`
}

type HandleResultOut struct {
	State state.State `json:"state"`
}

type ErrorOut struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}
