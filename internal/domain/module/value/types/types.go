package types

import "regexp"

type (
	MessageID string
	QueueID   int
	// GroupName  使用了 regexp.Regexp 的 MatchString，是为了与 MessageID 等相同原始类型的区分，不代表可修改底层类型
	GroupName string

	// SubscriptionRule 初始化时向中间件注册各个消费者的
	SubscriptionRule map[QueueID][]*regexp.Regexp
)
