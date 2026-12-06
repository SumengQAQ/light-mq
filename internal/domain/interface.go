package domain

import "context"

type Repository interface {
	// FindClaimableGroup 返回的事件组不能直接进行分发的匹配，参见 EventGroup.IsValid
	FindClaimableGroup(ctx context.Context, queueID QueueID) (EventGroup, error)
	// RecordAbnormal 即使抛出了异常也没事，因为异常的事件组本来就不会被分发
	RecordAbnormal(ctx context.Context, queueID QueueID, groupName GroupName) error
	// RecordAbnormalWithBatch 是 RecordAbnormal 的批量版本，方便对接 GetDefinitelyAnomalousEventGroups
	RecordAbnormalWithBatch(ctx context.Context, queueIDs []QueueID, groupNames []GroupName) error
	AddNewEvent(ctx context.Context, event Event) error
	UpdateEventGroupState(ctx context.Context, eventGroup EventGroup) error
	GetEventGroup(ctx context.Context, queueID QueueID, groupName GroupName) (EventGroup, error)
	GetDefinitelyAnomalousEventGroups(ctx context.Context) ([]EventGroup, error)
	// NOTE 因为目前理论上不需要条件更新了……所以好像也不需要这些方法了，让领域服务去得到最新状态之后直接更新即可
	// MarkProcessing(ctx context.Context, queueID QueueID, groupName GroupName) error
	// ApplyResult(ctx context.Context, result Result) error

	// TODO 其实还有从异常表移除事件组、超时后失败一次，以及各种批处理的变体……
}
