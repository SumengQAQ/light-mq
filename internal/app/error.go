package app

// CanDistinguishRetryable 判断此应用服务异常是否可重试
//
// 禁止重复包装错误结构体，这可能会掩盖最初始的错误
// 异常只能包装 fmt.Errorf，严禁执行任何可能改变重试语义的方法，多处异常叠加会让重试语义无法确定
type CanDistinguishRetryable interface {
	Retryable() bool
}

// 检查项			安全									危险
// 构造时			只赋值，无 I/O，无业务调用				查 DB、调 API、做复杂计算
// 透传时			只用 "fmt.Errorf(""...: %w"", err)"	用 %v、手动拼字符串、换类型
// Retryable()		返回固定字段/常量						调用其他函数、依赖运行时状态
// 中间层职责			只加上下文字符串						重新解释错误、追加元数据、改变语义

// 不过这块也只会在应用服务层出现，应该也不会再去嵌套了，因为再上面就是路由层了……
// 每一层只有一个异常，靠对应层的 Error 定位
// 领域层和基础设施层并没有方法的互相依赖，所以这两层异常并不会嵌套
// 只有路由层或者应用服务层会套着底下的

type EventServiceError struct {
	retryAble bool
	Msg       string
	Err       error
}

func (e EventServiceError) Retryable() bool {
	return e.retryAble
}

func (e EventServiceError) Error() string {
	return e.Msg
}

func (e EventServiceError) Unwrap() error {
	return e.Err
}
