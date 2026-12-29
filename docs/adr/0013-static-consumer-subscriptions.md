# ADR-0013：基于 Handler 的静态订阅规则与事件路由

## 状态

已接受。订阅规则值对象、`Consumer` / `ConsumerGateway` 接口、`InitializeService` 的订阅收集、`EventGroup.GetClaim` 的匹配以及远程 `Send` 都已落地；本地消费者的 `Send` 示例和测试尚未补齐。

## 背景

light-mq 采用推模式，由中间件主动匹配事件组并将匹配结果投递给对应的处理器（Handler）。

不同 Handler 可能具有不同的订阅需求，包括：

- 需要接收的队列（Queue）。
- 感兴趣的事件组名称模式。

由于不同 Handler 的匹配需求可能不同，将所有订阅规则统一放入数据库查询中并不合适。

特别是正则表达式匹配，如果将其交给数据库执行，会引入数据库实现与订阅规则之间的耦合，也可能产生不可预测的查询开销。

此外，动态注册 Handler 需要处理中间件运行期间的注册、注销、订阅变更及生命周期管理问题。当前设计不希望引入这些复杂性。

因此，需要确定订阅规则的归属、表达方式，以及中间件如何在初始化阶段构建路由关系。

## 决策

### 一、采用推模式

由中间件负责事件组匹配及 Handler 投递。

Handler 不主动向数据库查询符合自身订阅条件的事件组。

中间件在应用层完成订阅规则匹配，数据库不承担正则表达式匹配职责。

### 二、由 Consumer 统一提供订阅声明

一个 Consumer 内部可以包含多个 Handler，每个 Handler 可以具有独立的订阅规则。

Consumer 提供统一的订阅声明接口，中间件通过该接口获取其内部需要注册的 Handler 及对应订阅规则。

概念结构：

```go
type Consumer interface {
    Subscription() []HandlerSubscription
}

type HandlerSubscription struct {
    Rule Rule
    Send func(context.Context, []byte) error
}
```

上述接口仅表示设计关系，最终接口签名待实现时确定。

一个 Consumer 可以声明多个 Handler，不要求一个 Consumer 只能对应一条订阅规则。

### 三、Rule 采用值对象

订阅规则由一个独立的值对象表达：

```go
type Rule struct {
    QueueIDs []types.QueueID
    Regexp   *regexp.Regexp
}
```

其中：

- `QueueIDs`：允许匹配的队列 ID 集合。
- `Regexp`：用于匹配事件组名称的正则表达式。

每个 Handler 对应一个 Rule。

一个 Handler 可以订阅多个队列，但只使用一个正则表达式约束事件组名称。

这样避免了为每个队列分别维护正则表达式映射，也避免了同一 Handler 因多个正则规则产生重复投递资格的问题。

### 四、通过 CanClaim 判断事件组是否匹配

每个 `HandlerSubscription` 提供 `CanClaim(queueID, groupName) bool`，先检查 QueueID 再匹配正则；`EventGroup.GetClaim` 按订阅列表顺序逐个调用，返回第一个匹配的 `Send` 函数：

```go
func (e EventGroup) GetClaim(handlerSubscriptions []subscription.HandlerSubscription) (func(context.Context, []byte) error, error)
```

匹配过程分为两个阶段：

1. 检查事件组所属 Queue 是否包含在订阅规则中。
2. 检查事件组名称是否匹配订阅规则中的正则表达式。

只有两个条件同时成立，事件组才符合该 Handler 的订阅规则。

使用 QueueID 进行前置过滤，可以避免对不相关队列执行正则表达式匹配。

全部不匹配时返回 `ErrCouldNotMatchAnyOne`。

### 五、初始化阶段构建静态路由关系

中间件在初始化阶段获取全部 Consumer 的订阅声明，并将其合并为统一的 Handler 订阅集合。

初始化流程：

1. 获取全部 Consumer 实例。
2. 调用各 Consumer 的订阅声明接口。
3. 收集其内部所有 Handler 及对应 Rule。
4. 校验订阅声明。
5. 构建统一的静态路由关系。
6. 初始化成功后进入运行阶段。

订阅规则在初始化时确定，运行期间不支持动态注册、注销或修改。

如果订阅规则不合法，初始化应当失败，不允许使用不完整的路由关系启动中间件。

### 六、运行期间执行 Handler 级别的匹配

路由系统以 Handler 为匹配单位。

对于每个待匹配的事件组，按订阅列表顺序逐个检查 Handler 的 Rule，第一个匹配成功的 Handler 拿到事件组，由 `GetClaim` 返回它的 `Send` 函数。

不同 Handler 的匹配范围不应重叠：重叠时只有排在前面的会匹配到，后面的永远拿不到。正则之间的重叠不好在初始化时静态检查，所以初始化不做去重校验，真正的归属由运行期的顺序匹配决定。

不同 Handler 的订阅规则互相独立，不因它们属于同一个 Consumer 而共享匹配条件。

### 七、匹配复杂度与性能权衡

设：

- N 为需要匹配的事件组数量。
- M 为 Handler 数量。

当前设计采用逐个检查 Handler 订阅规则的方式，最坏情况下需要进行近似 O(N × M) 次规则判断。

此外，每次规则判断还包含 QueueID 集合检查和正则表达式匹配。

该设计优先保证订阅规则表达能力与实现简单性，暂不引入额外的索引结构或复杂路由优化。

如果未来压测发现匹配成本成为瓶颈，再考虑根据 QueueID 建立候选 Handler 索引，减少无关规则的检查。

当前不为了尚未验证的性能问题提前增加路由系统复杂度。

### 八、发送由 HandlerSubscription 携带的 Send 完成

`GetClaim` 返回的不是地址，而是 `HandlerSubscription` 上的 `Send func(context.Context, []byte) error`：

```go
type HandlerSubscription struct {
    Rule
    Send func(context.Context, []byte) error
}
```

调用方只认这个签名，不关心 Handler 在本地还是远程：

- 本地：`Send` 就是消费者自己提供的函数，`LocalSubscriptions` 原样收集
- 远程：`RemoteSubscriptions.GetSubscriptions` 从 `SubscriptionDTO` 拿到 `handler_url`，用 `Send(handlerURL)` 生成闭包，把 `data` 序列化成 JSON，带上 `Content-Type: application/json` POST 过去；响应不是 2xx 就算失败

调用点在 `SubmitService.ScanAndSubmit` 的事务里：

```
GetEventGroup → MarkProcessing → GetClaim（拿 Send）→ Send(ctx, eventGroup) → UpdateEventGroupState
```

远程 `Send` 的错误统一用 `fault.OpError` 包装，`Op` 是 `RemoteGateway.Send`：

| 出错点 | Err | Retry |
| --- | --- | --- |
| `json.Marshal` 失败 | `ErrEncode` | `RetryForbidden` |
| 创建请求失败 | `ErrRequestBuild` | `RetryForbidden` |
| `Do` 超时 | `ErrTimeout` | `RetryAllowed` |
| `Do` 其他失败 | `ErrRequest` | `RetryAllowed` |
| 响应非 2xx | `ErrBadStatus` | `RetryForbidden` |

`ErrTimeout`、`ErrRequest`、`ErrBadStatus` 与仓储共享同一个语义，值统一定义在 `internal/infra/errors.go`，`gateway` 和 `repository` 各自用别名引用。

`ErrTimeout` 和 `ErrRequest` 标成 `RetryAllowed` 有一个前提：**消费者已经做了幂等处理**。投递语义是至少一次，发送超时或失败后重试，同一个事件组会被重复投递一次；如果消费者没有幂等能力，重试就会造成重复消费。所以消费者有没有幂等，决定了超时之后能不能重试；拿不准的时候不要标 `RetryAllowed`，留给 `RetryUnknown`。

`RetryUnknown` 就是为这种“要看上下文才能定”的情况留的。

## 影响

### 正面影响

- 订阅规则由 Handler 自身声明，职责归属明确。
- 一个 Consumer 可以组织多个具有不同订阅规则的 Handler。
- 一个 Handler 可以订阅多个 Queue。
- 每个 Handler 只需要一个正则表达式。
- 正则匹配在应用层完成，避免数据库承担复杂匹配逻辑。
- 初始化阶段完成订阅关系构建，运行期间不需要动态维护订阅状态。
- Rule 成为独立值对象，便于测试、复用和后续扩展。
- 本地和远程 Handler 共用同一个 `Send` 签名，应用服务不需要区分。

### 负面影响

- 正则表达式匹配可能产生较高的 CPU 开销。
- 当前匹配方式在事件组数量与 Handler 数量增加时，可能产生近似乘积级别的匹配成本。
- 不支持运行期间动态修改订阅规则。
- 初始化阶段需要收集和校验全部 Handler 的订阅声明。
- Consumer 与中间件之间需要遵循约定的订阅声明接口。
- `Send` 是函数值，不能序列化也不能比较，不能靠它做去重或持久化。

## 当前实现与差距

已完成：

- `Rule` 是独立值对象，`QueueIDs` 用切片，`Regexp` 用已编译的正则指针。
- `HandlerSubscription` 包含 `Rule` 和 `Send` 函数，`CanClaim` 按 QueueID 加正则匹配。
- `port.Consumer` 和 `port.ConsumerGateway` 定义了订阅声明与拉取接口。
- `LocalSubscriptions` 收集本地 Consumer 的订阅，`RemoteSubscriptions` 通过 HTTP 拉取 `SubscriptionDTO`，并为每个 Handler 生成 HTTP POST 的 `Send`。
- `InitializeService.Initialize` 通过 `ConsumerGateway.GetSubscriptions` 收集订阅。
- `EventGroup.GetClaim` 按顺序匹配并返回第一个匹配的 `Send`。
- `SubmitService.ScanAndSubmit` 在事务里 `GetClaim` 后调用 `Send`。

尚待完成：

- 本地 Consumer 的 `Send` 实现示例和测试。
- 初始化阶段的 `Rule` 合法性集中校验（正则已在 DTO 解析时编译）。
- 多事件组与多 Handler 场景下的性能测试。

## 验证计划

已覆盖：QueueID 与正则匹配 / 不匹配、第一个不匹配第二个匹配。

剩余：

1. 验证一个 Handler 订阅多个 Queue 时，各队列均能正确匹配。
2. 验证一个 Consumer 可以声明多个具有不同规则的 Handler。
3. 验证初始化阶段能够发现非法订阅声明。
4. 验证初始化完成后订阅关系保持静态。
5. 验证多个 Handler 订阅重叠时的归属。
6. 通过压测观察不同事件组数量和 Handler 数量下的匹配开销。