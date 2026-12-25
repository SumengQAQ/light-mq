package event

import (
	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

// Event 这个在数据库里面的时候还是用个外键啥的吧，把公共的部分提取出来得了
// 这样的话 CheckEventGroupIsValid 也能少检查一些
type Event struct {
	types.EventID
	event_group_id.EventGroupID
	Seq     int
	End     bool
	Payload []byte
}

func NewEvent(
	eventID types.EventID,
	eventGroupID event_group_id.EventGroupID,
	seq int,
	end bool,
	payload []byte,
) (Event, error) {
	const Op = "NewEvent"
	if seq <= 0 {
		return Event{}, fault.OpError{
			Op:    Op,
			Err:   ErrInvalidSequence,
			Retry: config.RetryForbidden,
		}
	}
	return Event{
		EventID:      eventID,
		EventGroupID: eventGroupID,
		Seq:          seq,
		End:          end,
		Payload:      payload,
	}, nil
}
