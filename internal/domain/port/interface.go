package port

import (
	"context"
	"database/sql"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
)

type Repository interface {
	// FindClaimableGroup 返回符合组状态表领取条件的事件组
	FindClaimableGroup(ctx context.Context, queueID types.QueueID) ([]event_group.EventGroup, error)
	AddNewEvent(
		ctx context.Context,
		event event.Event,
		timeAbstract Time,
	) error
	UpdateEventGroupState(
		ctx context.Context,
		eventGroup event_group.EventGroup,
		timeAbstract Time,
	) error
	GetEventGroup(
		ctx context.Context,
		eventGroupID event_group_id.EventGroupID,
	) (event_group.EventGroup, error)
	GetEventGroupWithoutTerminal(
		ctx context.Context,
		eventGroupID event_group_id.EventGroupID,
	) (event_group.EventGroup, error)
	// NOTE 因为目前理论上不需要条件更新了……所以好像也不需要这些方法了，让领域服务去得到最新状态之后直接更新即可
	// MarkProcessing(ctx context.Context, queueID QueueID, groupName GroupName) error
	// ApplyResult(ctx context.Context, result Result) error

	// TODO 其实还有超时后失败一次，以及各种批处理的变体……

	EnableEventTimer(
		ctx context.Context,
		eventGroupID event_group_id.EventGroupID,
		timeAbstract Time,
		leSeq int,
		timeout time.Duration,
	) error
	GetEventGroupsWhichUnreachedTimeout(
		ctx context.Context,
		timeAbstract Time,
	) ([]event_group.EventGroup, error)
	GetEventGroupsWhichPendingTimeout(
		ctx context.Context,
		timeAbstract Time,
		timeout time.Duration,
	) ([]event_group.EventGroup, error)
	GetEventGroupsWhichProcessingTimeout(
		ctx context.Context,
		timeAbstract Time,
		timeout time.Duration,
	) ([]event_group.EventGroup, error)
	CleanUpTimeoutTable(
		ctx context.Context,
		eventGroupID event_group_id.EventGroupID,
		gtSeq int,
	) error
}

// Time 为了以后的测试，需要把时间相关的方法依赖注入
type Time interface {
	Now() time.Time
	Sleep(d time.Duration)
}

type TransactionManager interface {
	ObtainDatabaseConnection() *sql.DB
	WithinTransaction(
		ctx context.Context,
		repo Repository,
		fn func(ctx context.Context, repo Repository) error,
	) error
}

type Consumer interface {
	Subscription() []subscription.HandlerSubscription
}

type ConsumerGateway interface {
	GetSubscriptions(ctx context.Context) ([]subscription.HandlerSubscription, error)
}

type ResultReporter interface {
	Report(ctx context.Context, result result.Result) (state.State, error)
}

type EventSubmitter func(
	ctx context.Context,
	eventGroupID event_group_id.EventGroupID,
	seq int,
	end bool,
	payload []byte,
) (types.EventID, error)

type RetrievePrimaryKey interface {
	Get() types.EventID
}
