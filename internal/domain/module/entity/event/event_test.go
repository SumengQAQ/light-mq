package event

import (
	"errors"
	"testing"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
)

func TestNewEvent(t *testing.T) {
	gid := event_group_id.EventGroupID{QueueID: 1, GroupName: "group1"}

	got, err := NewEvent("m1", gid, 1, true, []byte("hi"))
	if err != nil {
		t.Fatalf("期望没有错误，实际 %v", err)
	}
	if got.EventID != "m1" || got.Seq != 1 || !got.End || string(got.Payload) != "hi" {
		t.Fatalf("NewEvent() 得到 %+v", got)
	}

	_, err = NewEvent("m2", gid, 0, false, nil)
	if !errors.Is(err, ErrInvalidSequence) {
		t.Fatalf("期望 ErrInvalidSequence，实际 %v", err)
	}

	_, err = NewEvent("m3", gid, -1, false, nil)
	if !errors.Is(err, ErrInvalidSequence) {
		t.Fatalf("期望 ErrInvalidSequence，实际 %v", err)
	}
}
