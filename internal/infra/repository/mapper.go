package repository

import (
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
)

func fromEventToEventDB(event event.Event) EventDB {
	return EventDB{
		EventID:   event.EventID,
		QueueID:   event.QueueID,
		GroupName: event.GroupName,
		Seq:       event.Seq,
		End:       event.End,
		Payload:   event.Payload,
	}
}

func fromEventDBToEvent(eventDB EventDB) event.Event {
	return event.Event{
		EventID: eventDB.EventID,
		EventGroupID: event_group_id.EventGroupID{
			QueueID:   eventDB.QueueID,
			GroupName: eventDB.GroupName,
		},
		Seq:     eventDB.Seq,
		End:     eventDB.End,
		Payload: eventDB.Payload,
	}
}

func assembleEventGroup(eventDBs []EventDB, eventStateDB EventGroupStateDB) event_group.EventGroup {
	// FACT 肯定是同一组的
	events := make([]event.Event, len(eventDBs))
	for i, eventDB := range eventDBs {
		events[i] = fromEventDBToEvent(eventDB)
	}
	return event_group.EventGroup{
		EventGroupID: event_group_id.EventGroupID{
			QueueID:   eventStateDB.QueueID,
			GroupName: eventStateDB.GroupName,
		},
		Events: events,
		State:  state.ParseState(eventStateDB.State),
		Retry:  eventStateDB.Retry,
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
		QueueID:   eventGroup.EventGroupID.QueueID,
		GroupName: eventGroup.EventGroupID.GroupName,
		Amount:    len(eventGroup.Events),
		State:     eventGroup.State.String(),
		Retry:     eventGroup.Retry,
		End:       end,
		EndSeq:    endSeq,
	}
}
