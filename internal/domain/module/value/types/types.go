package types

type (
	EventID string
	QueueID int
	// GroupName  使用了 regexp.Regexp 的 MatchString，是为了与 EventID 等相同原始类型的区分，不代表可修改底层类型
	GroupName string
)
