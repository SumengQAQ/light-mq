# ADR-0009 用 OpError 在错误产生处标注重试能力

## 状态

已接受。`fault.OpError` 已落地，领域层和仓储层在返回错误时直接带上操作名和重试结论；应用服务层只负责加操作上下文，不再判断是否可重试。

## 背景

重试语义归谁，先后试过三种划分：

1. 每个领域或基础设施错误类型各自实现 `Retryable()`。撤回。
2. 应用服务层定义 `CanDistinguishRetryable` 和 `EventServiceError`，由用例决定。撤回。
3. 错误产生处用 `fault.OpError` 统一包装，重试能力跟着错误走。本决策采用。

前两种都是在错误之外再判一次，问题出在这：

- `Retryable()` 分散在错误类型上，被 `fmt.Errorf` 包装后外层断言不到；错误链上不同层还可能给出不同结论。
- 应用服务层收到错误时手里只剩一个 `err`，能判断的依据基本只有 `context.Canceled`、`DeadlineExceeded` 这类外层信号，具体是什么错还得 `errors.As` 还原。
- 同一个哨兵错误在各层的语义是固定的，重试结论也一样，拖到应用服务层再判没有额外收益。

## 决策

### OpError

`internal/fault` 定义统一的错误包装：

```go
type OpError struct {
    Op    string
    Err   error
    Retry config.RetryAbility
}
```

- `Op`：产生错误的方法名，例如 `AddNewEvent`、`FindClaimableGroup`
- `Err`：哨兵错误，调用方用 `errors.Is` 判断具体错误
- `Retry`：重试能力

`Error()` 输出 `<Op>: <Err>`，`Unwrap()` 返回 `Err`。

### RetryAbility

`RetryAbility` 定义在 `internal/config`，`OpError` 通过 `config.RetryAbility` 引用。

```go
type RetryAbility uint8

const (
    RetryUnknown RetryAbility = iota
    RetryAllowed
    RetryForbidden
)
```

用独立枚举而不是 bool，因为错误类型和是否可重试不一定一一对应。同一个 `ErrConflict` 在不同操作里以后可能给出不同结论。`RetryUnknown` 是零值，表示还没判断——比如发送超时后能不能重试，取决于消费者有没有做幂等（见 [ADR-0013](./0013-static-consumer-subscriptions.md)），这种要看上下文才能定下来的情况就留给它。

### 禁止嵌套

一条错误链里只有一个 `OpError`，由最靠近出错点的那层构造。外层只允许用 `fmt.Errorf("AddEvent: %w", err)` 添加上下文，禁止再用 `OpError` 包一层。

### 哨兵错误按层归属

- 领域层：`event/errors.go`、`event_group/errors.go`、`state/errors.go`
- 基础设施层：`internal/infra/errors.go` 的 `ErrNotFound`、`ErrAlreadyExists`、`ErrInvalidState`、`ErrConflict`、`ErrTimeout`、`ErrUnavailable`、`ErrBadResponse`。`repository` 和 `gateway` 用别名复用这些错误值，`gateway` 另有自己特有的 `ErrRequestBuild`、`ErrEncode`、`ErrDecode`

`OpError.Err` 指向其中一个。原来应用服务层的 `EventServiceError` 和 `CanDistinguishRetryable` 已删除，`app` 不再定义自己的错误类型。

## 当前的标注

仓储层：

```
FindClaimableGroup 无候选              ErrUnavailable     RetryAllowed
AddNewEvent EventID 重复               ErrConflict        RetryForbidden
AddNewEvent 同 seq 且内容一致          ErrAlreadyExists   RetryForbidden
AddNewEvent 同 seq 但内容不同          ErrConflict        RetryForbidden
AddNewEvent 已截止后又来 end           ErrDuplicateEndEvent  RetryForbidden
AddNewEvent seq 超过结束序号           ErrEventSeqExceedsEnd RetryForbidden
UpdateEventGroupState / GetEventGroup 找不到组  ErrNotFound   RetryForbidden
GetEventGroupWithoutTerminal 找不到     ErrNotFound        RetryForbidden
三个超时扫描无候选                     ErrUnavailable     RetryAllowed
```

网关层 `Send`：

```
marshal 失败                           ErrEncode          RetryForbidden
NewRequestWithContext 失败             ErrRequestBuild    RetryForbidden
Do 超时（context.DeadlineExceeded）    ErrTimeout         RetryAllowed
Do 其他失败                            ErrRequest         RetryAllowed
状态码非 2xx                           ErrBadStatus       RetryForbidden
```

领域层：

```
ErrInvalidSequence         RetryForbidden
ErrNoEventsInEventGroup    RetryForbidden
ErrInvalidStateTransition  RetryForbidden
```

`repository` 里的 `ErrInvalidState` 和 `ErrTimeout` 暂时没有使用；`ErrTimeout` 在网关的 `Send` 里使用，`ErrBadResponse` 只在网关使用。

## 影响

- 新增错误点时必须在 `fault.OpError` 里选一个 `RetryAbility`，漏填会得到 `RetryUnknown`。
- 路由层用 `errors.As` 从错误链里找到 `OpError`，读 `Retry` 决定是否重试，不再查找应用服务层的自定义错误。
- 应用服务层只做 `fmt.Errorf("...: %w", ...)` 的上下文包装。
- 如果同一个哨兵错误在不同操作里需要不同结论，在各自的 `OpError` 构造处分别写即可，不用改错误类型。
- 退避、次数上限、调度策略仍然归路由层。

## 错误传播示意

```mermaid
flowchart LR
    D[领域层 fault.OpError] --> A[应用服务层 fmt.Errorf 加操作上下文]
    R[仓储层 fault.OpError] --> A
    A --> RT[路由层 errors.As 找到 OpError]
    RT -->|RetryAllowed| RETRY[按路由策略重试]
    RT -->|RetryForbidden| STOP[返回错误]
    RT -->|RetryUnknown| UNK[未分类，按未知处理]
```
