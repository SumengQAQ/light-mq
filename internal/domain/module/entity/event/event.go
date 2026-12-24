package event

import (
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/identifier"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
)

// Event 这个在数据库里面的时候还是用个外键啥的吧，把公共的部分提取出来得了
// 这样的话 CheckEventGroupIsValid 也能少检查一些
type Event struct {
	types.MessageID
	identifier.Identifier
	Seq     int
	End     bool
	Payload []byte
}

func NewEvent(messageId types.MessageID,
	identifier identifier.Identifier,
	seq int,
	end bool,
	payload []byte,
) (Event, error) {
	if seq <= 0 {
		return Event{}, ErrInvalidSequence
	}
	return Event{
		MessageID:  messageId,
		Identifier: identifier,
		Seq:        seq,
		End:        end,
		Payload:    payload,
	}, nil
}
