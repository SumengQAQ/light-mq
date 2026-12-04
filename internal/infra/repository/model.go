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

// EventStateDB 中把 State Retry 都提取出来了，所以 domain.CheckEventGroupIsValid 可以省去对这两项的检查
//
// 此处 Amount == EndSeq 时，意味着全部事件已集齐
// 首先在插入截止事件的时候，会清理这个事件组中Seq大于截止事件的事件
// 清理后，若 Amount == EndSeq，意味着中间没有空缺
//
// 但是还可能有重复的，不过这种读取之后会被 domain.CheckEventGroupIsValid 检查
type EventStateDB struct {
	QueueID   domain.QueueID
	GroupName domain.GroupName
	Amount    int
	State     domain.State
	Retry     int
	End       bool
	EndSeq    int
}

type AbnormalDB struct {
	QueueID   domain.QueueID
	GroupName domain.GroupName
}
