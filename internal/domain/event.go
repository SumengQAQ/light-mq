package domain

type (
	MessageID string
	QueueID   int
	// GroupName  使用了 regexp.Regexp 的 MatchString，是为了与 MessageID 等相同原始类型的区分，不代表可修改底层类型
	GroupName string
)

// Event 这个在数据库里面的时候还是用个外键啥的吧，把公共的部分提取出来得了
// 这样的话 CheckEventGroupIsValid 也能少检查一些
type Event struct {
	MessageID MessageID
	QueueID   QueueID
	GroupName GroupName
	Seq       int
	End       bool
	Payload   []byte
}
