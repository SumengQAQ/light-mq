package domain

import (
	"context"
	"time"
)

type Repository interface {
	// FindClaimableGroup 返回符合组状态表领取条件的事件组。
	FindClaimableGroup(ctx context.Context, queueID QueueID) (EventGroup, error)
	AddNewEvent(
		ctx context.Context,
		event Event,
		canGetNow CanGetNow,
	) error
	UpdateEventGroupState(
		ctx context.Context,
		eventGroup EventGroup,
		canGetNow CanGetNow,
	) error
	GetEventGroup(ctx context.Context, eventGroupIdentifier EventGroupIdentifier) (EventGroup, error)

	// NOTE 因为目前理论上不需要条件更新了……所以好像也不需要这些方法了，让领域服务去得到最新状态之后直接更新即可
	// MarkProcessing(ctx context.Context, queueID QueueID, groupName GroupName) error
	// ApplyResult(ctx context.Context, result Result) error

	// TODO 其实还有超时后失败一次，以及各种批处理的变体……

	EnableEventTimer(
		ctx context.Context,
		eventGroupIdentifier EventGroupIdentifier,
		canGetNow CanGetNow,
		leSeq int,
		timeout time.Duration,
	) error
	GetEventGroupsWhichUnreachedTimeout(
		ctx context.Context,
		canGetNow CanGetNow,
	) ([]EventGroup, error)
	GetEventGroupsWhichPendingTimeout(
		ctx context.Context,
		canGetNow CanGetNow,
		timeout time.Duration,
	) ([]EventGroup, error)
	GetEventGroupsWhichProcessingTimeout(
		ctx context.Context,
		canGetNow CanGetNow,
		timeout time.Duration,
	) ([]EventGroup, error)
}

// CanGetNow 为了以后的测试，需要把时间相关的方法依赖注入
type CanGetNow interface {
	Now() time.Time
}
