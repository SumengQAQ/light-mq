package repository

import (
	"github.com/SumengQAQ/light-mq/internal/domain"
)

func fromEventToEventDB(event domain.Event) EventDB {
	return EventDB{
		MessageID:            event.MessageID,
		EventGroupIdentifier: event.EventGroupIdentifier,
		Seq:                  event.Seq,
		End:                  event.End,
		Payload:              event.Payload,
	}
}

func fromEventDBToEvent(eventDB EventDB) domain.Event {
	return domain.Event{
		MessageID:            eventDB.MessageID,
		EventGroupIdentifier: eventDB.EventGroupIdentifier,
		Seq:                  eventDB.Seq,
		End:                  eventDB.End,
		Payload:              eventDB.Payload,
	}
}

func assembleEventGroup(eventDBs []EventDB, eventStateDB EventGroupStateDB) domain.EventGroup {
	// FACT 肯定是同一组的
	events := make([]domain.Event, len(eventDBs))
	for i, eventDB := range eventDBs {
		events[i] = fromEventDBToEvent(eventDB)
	}
	return domain.EventGroup{
		EventGroupIdentifier: eventStateDB.EventGroupIdentifier,
		Events:               events,
		State:                eventStateDB.State,
		Retry:                eventStateDB.Retry,
	}
}

func deconstructEventGroup(eventGroup domain.EventGroup) ([]EventDB, EventGroupStateDB) {
	eventDBs := make([]EventDB, len(eventGroup.Events))
	end := false
	endSeq := 0
	for i, event := range eventGroup.Events {
		eventDBs[i] = fromEventToEventDB(event)
		// 不需要担心多个截止事件，因为写入的时候就有防御了
		if event.End {
			end = true
			endSeq = event.Seq
		}
	}
	return eventDBs, EventGroupStateDB{
		EventGroupIdentifier: eventGroup.EventGroupIdentifier,
		Amount:               len(eventGroup.Events),
		State:                eventGroup.State,
		Retry:                eventGroup.Retry,
		End:                  end,
		EndSeq:               endSeq,
	}
}
