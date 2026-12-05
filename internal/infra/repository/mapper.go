package repository

import "github.com/SumengQAQ/light-mq/internal/domain"

func fromEventToDB(event domain.Event) (EventDB, EventStateDB) {
	return EventDB{
			MessageID: event.MessageID,
			QueueID:   event.QueueID,
			GroupName: event.GroupName,
			Seq:       event.Seq,
			End:       event.End,
			Payload:   event.Payload,
		}, EventStateDB{
			QueueID:   event.QueueID,
			GroupName: event.GroupName,
			Amount:    1,
			State:     event.State,
			Retry:     event.Retry,
			End:       event.End,
			EndSeq:    event.Seq,
		}
}

func fromDBToEvent(eventDB EventDB, eventStateDB EventStateDB) domain.Event {
	// FACT 这两个必定是同一个消息组的
	return domain.Event{
		MessageID: eventDB.MessageID,
		QueueID:   eventDB.QueueID,
		GroupName: eventDB.GroupName,
		Seq:       eventDB.Seq,
		End:       eventDB.End,
		State:     eventStateDB.State,
		Retry:     eventStateDB.Retry,
		Payload:   eventDB.Payload,
	}
}
