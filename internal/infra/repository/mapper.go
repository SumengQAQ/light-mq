package repository

import (
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
)

func fromEventToEventDB(event event.Event) EventDB {
	return EventDB{
		MessageID:    event.EventID,
		EventGroupID: event.EventGroupID,
		Seq:          event.Seq,
		End:          event.End,
		Payload:      event.Payload,
	}
}

func fromEventDBToEvent(eventDB EventDB) event.Event {
	return event.Event{
		EventID:      eventDB.MessageID,
		EventGroupID: eventDB.EventGroupID,
		Seq:          eventDB.Seq,
		End:          eventDB.End,
		Payload:      eventDB.Payload,
	}
}

func assembleEventGroup(eventDBs []EventDB, eventStateDB EventGroupStateDB) event_group.EventGroup {
	// FACT 肯定是同一组的
	events := make([]event.Event, len(eventDBs))
	for i, eventDB := range eventDBs {
		events[i] = fromEventDBToEvent(eventDB)
	}
	return event_group.EventGroup{
		EventGroupID: eventStateDB.EventGroupID,
		Events:       events,
		State:        eventStateDB.State,
		Retry:        eventStateDB.Retry,
	}
}

func deconstructEventGroup(eventGroup event_group.EventGroup) ([]EventDB, EventGroupStateDB) {
	eventDBs := make([]EventDB, len(eventGroup.Events))
	end := false
	endSeq := 0
	for i, eachEvent := range eventGroup.Events {
		eventDBs[i] = fromEventToEventDB(eachEvent)
		// 不需要担心多个截止事件，因为写入的时候就有防御了
		if eachEvent.End {
			end = true
			endSeq = eachEvent.Seq
		}
	}
	return eventDBs, EventGroupStateDB{
		EventGroupID: eventGroup.EventGroupID,
		Amount:       len(eventGroup.Events),
		State:        eventGroup.State,
		Retry:        eventGroup.Retry,
		End:          end,
		EndSeq:       endSeq,
	}
}
