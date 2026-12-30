# ADR-0014：统一本地与远程接口并在装配层注入

## 状态

已接受，部分被 ADR-0015 取代。远程参考实现和四个 examples 仍保留（远程参考实现后来合并为 `gateway.RemoteClient`）；关于 `App.Submitter` / `App.Reporter` 注入和本地/远程必须成对选择的部分已由 ADR-0015 取消。

## 背景

light-mq 在三处与外部打交道：

1. 接收事件（生产者 → 中间件）
2. 分发事件组（中间件 → 消费者）
3. 接收处理结果（消费者 → 中间件）

第 2、3 步都属于消费者侧，必须成对地采用本地或远程方式：本地消费者通过函数调用分发、再直接回写结果；远程消费者通过 HTTP 接收事件、再通过 HTTP 回写结果。

第 1 步是独立的一条维度，与消费者位于本地还是远程无关：生产者可以在中间件进程内直接调用，也可以从其他进程通过 HTTP 提交。

此前实现的问题是：

- 本地发事件直接调用应用服务，远程发事件走 HTTP，两者签名的返回值不一致（一个返回事件实体，一个返回事件 ID），调用方需要知道具体类型。
- 为了给本地 submitter 提供入口，曾把 `AddEvent` 放进 `SubmitService` 的字段，并在构造函数内部直接写死创建。这样做只是把方法搬成了字段，没有真正做到可切换的依赖注入。
- `SubmitService` 同时承担“接收事件”和“扫描分发”两件事，而后者才依赖订阅列表，前者不依赖，导致装配顺序混乱。
- `Router` 是 HTTP 入口，属于远程才需要的层；本地入口应当跳过它直接调用本地写事件逻辑。

因此需要确定统一接口的形态、实现归属、`Router` 的依赖来源以及装配阶段的注入方式。

## 决策

### 一、事件入口统一为函数类型

事件入口使用函数类型而不是带单个方法的接口：

```go
type EventSubmitter func(
    ctx context.Context,
    eventGroupID event_group_id.EventGroupID,
    seq int,
    end bool,
    payload []byte,
) (types.EventID, error)
```

返回值只保留 `types.EventID`。调用方只关心事件是否被接收以及事件 ID，不需要接触 `event.Event` 领域实体。

### 二、本地和远程各提供一份实现

两份实现都放在 `internal/infra/gateway`：

- 本地：`NewLocalEventSubmitter` 直接执行写事件逻辑（新建事件、写入事件表和计时表、结束事件时清理超界计时），不经过网络和路由。
- 远程：`NewRemoteEventSubmitter` 将请求序列化后 POST 到中间件的 `/events`，解码响应并返回事件 ID；错误使用 `fault.OpError` 包装，重试能力按发送失败 / 超时和响应错误分类。

远程发事件和远程回写一样，是写给仓库外生产者 / 消费者参考的示例实现，在代码注释中注明：对方的代码不在本仓库，DTO 需要复制过去或抽成公共包。

消费者侧沿用相同模式：

- 订阅拉取：`port.ConsumerGateway`，本地 `LocalSubscriptions`，远程 `RemoteSubscriptions`。
- 结果回写：`port.ResultReporter`，本地 `LocalResultReporter`，远程 `RemoteResultReporter`。

### 三、将 AddEvent 从 SubmitService 拆出

`SubmitService` 只保留扫描和分发职责，依赖订阅列表。接收事件拆成独立的 `port.EventSubmitter` 组件，不依赖订阅列表，因此可以在订阅收集之前构造，也不存在与 `SubmitService` 的循环依赖。

### 四、Router 固定使用本地写事件组件

`Router` 只服务远程 HTTP 入口，收到 `/events` 请求后必须调用本地写事件组件，不能调用外部注入的 submitter。否则当注入的是远程 submitter 时，`Router` 会向自己的 `/events` 再发一次 POST，形成自我调用循环。

这个依赖是固定的，不需要从 `Start` 传入：`container.NewRouter` 在内部创建本地组件并交给 `api.NewRouter`；`api` 层仍然只依赖 `port.EventSubmitter` 接口，不接触 repo、tx、time、pk。

两条路径最终落到同一份本地写事件逻辑：

```text
本地：submitter 直接调用 ─────────────────► 本地写事件逻辑
远程：submitter → HTTP /events → Router ──► 本地写事件逻辑
```

### 五、在装配层注入，不按环境写死

`cmd.App.Start` 接收外部准备好的依赖：

```go
Start(ctx, gateway, reporter, submitter) error
```

`Start` 负责收集订阅、装配 `SubmitService` 和 `Router`，并把 `reporter`、`submitter` 保存在 `App` 上供调用方使用。中间件本身不判断应该用本地还是远程实现，由启动方（examples）根据部署方式选择后传入。

依赖方向保持单向：

```text
examples → cmd → container → infra
```

### 六、装配流程概览

```mermaid
sequenceDiagram
    autonumber
    participant Main as 启动方
    participant App as 中间件
    participant Base as 基础组件
    participant Gate as 网关

    Main->>App: 创建中间件
    App->>Base: 初始化仓储、事务、日志、时间等
    Base-->>App: 基础依赖

    Note over Main,Gate: 按本地或远程准备消费者侧依赖和事件入口
    Main->>Gate: 创建订阅网关、结果回写器、事件提交器

    Main->>App: 启动，注入网关、回写器和事件提交器
    App->>Gate: 收集订阅
    Gate-->>App: 订阅列表
    App->>App: 装配扫描分发服务和路由
    App-->>Main: 启动完成

    Main->>App: 运行，启动后台循环和 HTTP 服务
    Main->>Gate: 通过事件提交器发送事件
    Note over Main,Base: 本地直接写事件；远程经过 HTTP 路由后落入同一份本地写事件逻辑
```

## 影响

### 正面影响

- 发事件、回写结果在本地和远程之间具有统一签名，调用方不需要区分实现类型。
- 本地入口跳过 HTTP 和路由层，减少一次网络往返。
- `Router` 的依赖固定明确，不存在远程 submitter 自我调用的循环风险。
- `SubmitService` 只负责扫描分发，职责单一，构造不再依赖订阅收集之外的东西。
- 装配集中在 `cmd.App.Start`，启动方只需决定使用哪组实现。
- 本地和远程实现都可以替换和单独测试。

### 负面影响

- 本地和远程各维护一份实现，两侧语义一致性需要靠测试保证。
- 远程实现的 DTO 定义位于中间件仓库；仓库外生产者 / 消费者需要复制或共享，当前只提供示例和注释说明。
- `App.Submitter`、`App.Reporter` 字段保存注入结果供调用方使用，中间件内部并不读取。

## 当前实现与差距

已完成：

- `port.EventSubmitter` 为函数类型，只返回 `types.EventID`。
- `gateway.NewLocalEventSubmitter` 与 `gateway.NewRemoteEventSubmitter` 返回 `port.EventSubmitter`。
- `LocalResultReporter` / `RemoteResultReporter`、`LocalSubscriptions` / `RemoteSubscriptions` 与对应的 `port` 接口。
- `SubmitService` 已移除 `AddEvent` 字段和构造参数，只保留 `ScanAndSubmit`。
- `container.NewRouter` 内部固定创建本地写事件组件；`Start` 不再传递该依赖。
- `cmd.App.Start` 接收 `gateway`、`reporter`、`submitter` 并完成装配。
- 四个 examples 跑通：`direct-local`、`http-local`、`direct-remote`、`http-remote`。
- `internal/infra/gateway/local_test.go` 覆盖本地 submitter 的正常写入、非法序号、重复 EventID、同序号相同 / 不同内容。

尚待完成：

- `RemoteEventSubmitter` 的错误分类与响应处理单元测试。
- 远程订阅和远程回写的单元测试。
- MySQL 仓储实现后，本地和远程链路的数据库集成验证。
- 若需要对外发布客户端 SDK，抽出独立 DTO 包或客户端包。

## 验证计划

已覆盖：

1. 本地 submitter 经由本地写事件组件写入事件并推进状态。
2. 远程 submitter 经由 HTTP `/events`、`Router` 写入事件。
3. 四种本地 / 远程组合的端到端示例均能完成事件提交、分发和结果回写。

剩余：

1. 远程 submitter 在超时、非 2xx、响应解析失败时的错误分类验证。
2. 远程订阅拉取和远程回写的故障路径验证。
3. 基于 MySQL 的本地与远程入口一致性验证。
