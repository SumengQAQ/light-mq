package repository

import (
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
)

// EventDB 保存单条事件内容；组内序号由 (QueueID, GroupName, Seq) 唯一约束保护。
// State、Retry 和收集进度统一保存在 EventGroupStateDB，不在每条事件上重复维护。
type EventDB struct {
	EventID   types.EventID   `db:"event_id"`
	QueueID   types.QueueID   `db:"queue_id"`
	GroupName types.GroupName `db:"group_name"`
	Seq       int             `db:"seq"`
	End       bool            `db:"end"`
	Payload   []byte          `db:"payload"`
}

// EventGroupStateDB 保存组级状态、重试次数、收集进度和更新时间，
// 同时作为事件写入、计时维护、正常领取和超时处理共用的物化互斥点。
//
// 首个结束事件确定 EndSeq，并清理此前写入的超界事件。结合组内 Seq 唯一的约束，
// End 为 true 且 Amount == EndSeq 时，表示组内事件已收齐。
//
// 成功插入新事件时应同步更新 Amount 和 UpdateAt，再维护序号计时记录，
// 这些操作属于同一个组级事务。UpdateAt 的实际维护尚待实现。
// 无结束标记的 Pending 超时和 Processing 超时使用组级更新时间；
// 较小序号未到达的超时则使用 EventTimeoutDB 中各位置的截止时间。
type EventGroupStateDB struct {
	QueueID   types.QueueID   `db:"queue_id"`
	GroupName types.GroupName `db:"group_name"`
	Amount    int             `db:"amount"`
	State     string          `db:"state"`
	Retry     int             `db:"retry"`
	End       bool            `db:"end"`
	EndSeq    int             `db:"end_seq"`
	UpdateAt  time.Time       `db:"update_at"`
}

// EventTimeoutDB 按事件组和 Seq 记录位置的等待截止时间或已到达标记，
// 同一组的同一序号应只有一条记录。独立存表便于扫描缺口超时，
// 避免把计时调度混入事件内容读取或正常领取流程。
//
// 新事件 seq=n 成功写入后，为 1..n-1 中尚无记录的位置建立截止时间；
// 已有位置不重新计时，n 对应的位置设为 config.Permanent，表示已经到达。
// 已到达标记保留，防止后续较大序号到达时重新启动这些位置的计时。
// Permanent 是哨兵值，不是实际到期时间，扫描时必须将其排除。
type EventTimeoutDB struct {
	QueueID   types.QueueID   `db:"queue_id"`
	GroupName types.GroupName `db:"group_name"`
	Seq       int             `db:"seq"`
	Timeout   time.Time       `db:"timeout"`
}

// 缺失序号超时采用两阶段读取：
//  1. 普通读取超时表，筛选非 Permanent 且已过期的记录，按组标识去重。
//     禁止对超时表做锁定扫描，避免时间范围上的锁影响计时记录写入。
//  2. 按候选组标识查询物化组状态行，在 WHERE 中限制 Pending 且未收齐，
//     并在同一次查询中申请该组状态行的排他锁，锁持有到事务提交。
//
// 候选只是扫描时的观察结果。若正常写入或领取先持有组锁，超时处理不能并发修改；
// 等待后按当前组状态匹配 WHERE，已收齐或已被领取的组不再返回，不匹配就不处理。
// 查询匹配并持锁后，应用服务直接调用 MarkDead 和 UpdateEventGroupState，
// 无需在聚合中重复判断同一组条件，也不需要在写回时再做一套条件更新。
// 收集超时直接将整组置为 Dead，不增加 Retry；整组计时记录的清理仍待接入。

// 无结束标记的 Pending 超时使用 State == Pending、End == false 和更新时间条件。
// MySQL 查询应预先计算 cutoff = now - PendingTimeout，再比较 UpdateAt <= cutoff，
// 避免在时间列上逐行做减法。筛选及状态写回仍由组状态行的排他锁和事务保护。
//
// 若结束事件先成功落库，End 已为 true，该组就不再匹配这条 Pending 超时查询；
// 已收齐则允许正常领取，仍有缺口则交给缺失序号超时处理。
// 普通事件先占用结束序号导致结束事件被唯一键拒绝，是 Pending 超时兜底的典型情况。
// 实际查询覆盖全部超过窗口且没有结束标记的 Pending 组，不单独识别序号占用原因。

// PendingTimeout 大于 UnreachedTimeout。新缺口计时和 UpdateAt 来自同一次成功写入，
// 因此缺口先达到截止时间；后续写入只刷新 UpdateAt，不顺延已有缺口的截止时间。
// 正常领取只看组状态、结束标记和完整性，不因 UpdateAt 较旧就拒绝已经收齐的组。
//
// 当前先按单扫描协程设计超时清理。真实数据库的索引、隔离级别和执行计划
// 会影响实际锁范围，需在 MySQL 实现阶段验证，不能仅凭时间条件断言临键锁范围。
// 以上事务与锁约束是数据库实现要求，当前内存仓储没有模拟这些并发保证。
// 详细流程与时序图见 docs/adr/0010-handle-group-timeouts.md。

// 对于 Processing 超时，处理方法与 Pending 超时类似
// 检索 where State == StateProcessing && UpdateAt <= ProcessingTimeout for update 即可
// 依靠 State 和 Pending 超时区分开，同时因为要求 StateProcessing，也不会和 FindClaimableGroupID 撞上
// 然后跟上 ProcessingTimeout + UpdateEventGroupState
