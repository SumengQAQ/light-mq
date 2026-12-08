package domain

import "context"

type Repository interface {
	// FindClaimableGroup 返回符合组状态表领取条件的事件组。
	FindClaimableGroup(ctx context.Context, queueID QueueID) (EventGroup, error)
	AddNewEvent(ctx context.Context, event Event) error
	UpdateEventGroupState(ctx context.Context, eventGroup EventGroup) error
	GetEventGroup(ctx context.Context, queueID QueueID, groupName GroupName) (EventGroup, error)

	// NOTE 因为目前理论上不需要条件更新了……所以好像也不需要这些方法了，让领域服务去得到最新状态之后直接更新即可
	// MarkProcessing(ctx context.Context, queueID QueueID, groupName GroupName) error
	// ApplyResult(ctx context.Context, result Result) error

	// TODO 其实还有超时后失败一次，以及各种批处理的变体……
}

// CanDistinguishRetryable 判断此异常是否可重试，不可重试的优先级最高。路由层只需要调用最外层的 Retryable 即可判断能否进行重试
// 实际上似乎只在路由层和基础设施层发生效力，因为其余层对于数据是如何的来的并不关心，因此无法决定是否重试
// 但是接口放在领域层的话，依赖方向是没什么问题的
//
// 示例代码如下
//
//	func (e ImplementError) Retryable() bool {
//		// 如果自己是不可重试的，直接 return false 即可
//
//		// 如果自己是可重试的
//		if multiErr, ok := e.(interface{ Unwrap() []error }); ok {
//			errs := multiErr.Unwrap()
//			canRetry := true
//			for _, err := range errs {
//				if !canRetry {
//					break
//				}
//				if canDistinguishRetryable, ok := err.(CanDistinguishRetryable); ok {
//					canRetry = canDistinguishRetryable.Retryable()
//				}
//			}
//			return canRetry
//		}
//
//		if multiErr, ok := e.(interface{ Unwrap() error }); ok {
//			err := multiErr.Unwrap()
//			if canDistinguishRetryable, ok := err.(CanDistinguishRetryable); ok {
//				return canDistinguishRetryable.Retryable()
//			}
//			return true
//		}
//
//		return true
//	}
//
// 虽然可能会造成多处代码的重复，但是好在这些代码的变更频率极低，且相对集中
type CanDistinguishRetryable interface {
	Retryable() bool
}
