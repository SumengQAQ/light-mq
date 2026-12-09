package repository

import (
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain"
)

type EventDB struct {
	MessageID domain.MessageID
	domain.EventGroupIdentifier
	Seq     int
	End     bool
	Payload []byte
}

// EventGroupStateDB 保存组级 State Retry 和结束边界
//
// 首先在插入截止事件的时候，会清理这个事件组中Seq大于截止事件的事件
// 清理后，若 Amount == EndSeq，意味着中间没有空缺
type EventGroupStateDB struct {
	domain.EventGroupIdentifier
	Amount   int
	State    domain.State
	Retry    int
	End      bool
	EndSeq   int
	UpdateAt time.Time
}

// EventTimeoutDB 是想着存着每一条事件的超时时间
// 只有三种超时情况：
// 1. 普通事件占用了截止事件的 Seq, Pending超时
// 2. 一个较大的事件到达了，但是较小的事件仍未到达，等待后超时
// 3. Processing 超时
//
// 其中只有2需要给每个事件单独计时，1和3通过 EventGroupStateDB.UpdateAt 来解决
type EventTimeoutDB struct {
	MessageID domain.MessageID
	domain.EventGroupIdentifier
	Timeout time.Time
}

// NOTE 一个协程定期扫 EventTimeoutDB，先找到因第二种情况超时的对应事件组
// 此时这个组不可能满足 FindClaimableGroup 的要求，只剩下与 AddNewEvent 竞争的情况
// 第二种情况的超时会与 AddNewEvent 竞争 EventGroupStateDB 的互斥锁
// 但是如果是先 AddNewEvent，此时满足条件了再被插入了 FindClaimableGroup，然后超时才执行就会出问题
// 所以超时也需要用条件更新（已被聚合方法取代）
// 最后，从 EventTimeoutDB 种删除这个事件组的超时信息
// 如果是多个协程，处理办法同 FindClaimableGroup

// WARN 理论上会出现其实过时了，但是读-改之间被插入了 AddNewEvent 与 FindClaimableGroup，导致组集齐又被分发的情况
// 这时候超时应该失败
// 对于去重：中间件使用唯一键、消费者自行实现，但窗口远大于超时窗口，且触发此类超时是在首次到达消费者前的
// 故接受这种情况，因为此情况的波动较小且极难触发，且对于去重无影响

// NOTE 为什么不直接把 Timeout 放到 EventDB 中
// 如果放到了 EventDB 中，那查超时的时候就首先需要通过 EventGroupStateDB
// 但是 EventGroupStateDB 中没有足够的信息来体现事件级别的超时
// 处理的流程可能会衔接在 FindClaimableGroup 后，造成职责混乱
