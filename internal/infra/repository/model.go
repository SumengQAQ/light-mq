package repository

import "github.com/SumengQAQ/light-mq/internal/domain"

type EventDB struct {
	MessageID domain.MessageID
	QueueID   domain.QueueID
	GroupName domain.GroupName
	Seq       int
	End       bool
	Payload   []byte
}

// EventGroupStateDB 保存组级 State Retry 和结束边界
//
// 首先在插入截止事件的时候，会清理这个事件组中Seq大于截止事件的事件
// 清理后，若 Amount == EndSeq，意味着中间没有空缺
type EventGroupStateDB struct {
	QueueID   domain.QueueID
	GroupName domain.GroupName
	Amount    int
	State     domain.State
	Retry     int
	End       bool
	EndSeq    int
}
