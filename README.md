# light-mq

![Go](https://img.shields.io/badge/Go-1.26-00ADD8?flat-square&logo=go&logoColor=white)
![TLA+](https://img.shields.io/badge/TLA+-TLC%20verified-6f42c1?flat-square)

一个按**事件组**投递和消费的轻量消息队列实验项目。

现在有一份能跑起来的 Go 实现：内存仓储 + 应用服务，覆盖事件写入、领取、结果写回、三类超时和订阅初始化；状态机与并发行为用 TLA+ 做了分层建模；MySQL 仓储还是骨架，WAL 和批量落库暂时不做了。

## 项目想解决什么问题

light-mq 主要研究三个问题：

- 事件组如何落到消息队列的状态机和表结构中
- 消费者如何在重复投递时保持幂等
- 多个协程和多个消费者同时操作同一事件组时，如何避免状态被旧结果覆盖

TLA+ 用来在有限模型里检查动作交错，找状态机和并发时序中的反例。它不是代码生成器，也不能替代真实数据库、网络和进程故障的测试。

## 和其他学生项目的区别

大多数学生项目做到“能跑起来”就停了：一个 HTTP 接口、一张表、能增删改查就算完成。light-mq 把时间花在了“能跑起来之后”的部分：

- **用 TLA+ 验证并发**：状态机、数据库行为、超时、并发交错分成四层规约，用 TLC 穷举过 6,688 个不同状态，验证互斥、重试上限和两层精化关系；早期 v2 规约还留着一份 2.5 亿状态的检查记录。
- **本地和远程是同一套接口**：发事件、分发、回写各有本地 / 远程两份实现，统一实现同一个接口，由 `cmd.App.Start` 在装配层注入。本地直接落到业务逻辑、跳过路由和 HTTP，远程才经过 `Router`；换部署方式只换装配时传进去的实现，调用方代码不动。四种组合都有可运行示例。
- **每个决定都有 ADR**：14 篇架构决策记录，为什么这么选、放弃过什么、代价是什么都写着，不是拍脑袋定的。
- **纠结错误语义**：错误按层归类，每个错误在产生处就用 `fault.OpError` 带上操作名和重试能力，而不是一路 `if err != nil { return err }`。
- **把并发问题想在前头**：状态机挡住非法迁移、唯一索引兜底、超时表按序号位置计时、组与组之间单独开事务，这些在代码里都有对应的位置。
- **文档和代码一起走**：时序图、设计决策、ADR、测试保持同步，过时的描述会被改掉。

还有很多没做完的地方（MySQL 仓储还没写，WAL 和攒批先放着），但遇到的问题和思考的过程是真的。

## 作为 DDD 参考

这个项目的包结构是按 DDD 分层搭的，可以作为 Go 里落地 DDD 的一份参考：

- **领域层**（`internal/domain/module`）
  - 实体：`entity/event`、`entity/event_group`。聚合根是 `EventGroup`，管组级状态和迁移（`MarkProcessing`、`ApplyResult`、三类超时、`GetClaim`）；`Event` 只保留消息本身
  - 值对象：`value/state`（状态和迁移矩阵）、`value/event_group_id`、`value/subscription`（`Rule`、`HandlerSubscription`）、`value/result`、`value/types`
- **端口**（`internal/domain/port`）：`Repository`、`TransactionManager`、`Time`、`Consumer`、`ConsumerGateway`、`ResultReporter`、`EventSubmitter`、`RetrievePrimaryKey`，领域层只依赖这些接口
- **应用服务层**（`internal/app`）：`SubmitService`（扫描分发）、`ApplyResultService`、`TimeoutService`、`InitializeService`，负责用例编排和事务边界
- **装配层**（`cmd`、`internal/container`）：`cmd.App` 提供 `New / Start / Run / Close`，容器负责基础依赖，`Start` 注入订阅网关、结果回写器和事件提交器
- **接口层**（`internal/api`）：HTTP 路由，只做请求解析、错误映射和转发
- **基础设施层**（`internal/infra`）：`repository` 的内存实现和 MySQL 骨架、`gateway` 的本地 / 远程订阅、结果回写和事件提交、`logging`、`primary_key`

依赖方向是 `infra → port ← app → domain/module`，`examples → cmd → container` 单向装配，领域层不 import 基础设施。错误也按层归属，见 ADR-0009。

## 当前能跑什么

- `gateway.NewLocalEventSubmitter`（`port.EventSubmitter`）：本地写事件、维护序号计时表，收到结束事件时清理超界计时
- `gateway.NewRemoteEventSubmitter`（`port.EventSubmitter`）：通过 HTTP POST `/events` 提交事件
- `SubmitService.ScanAndSubmit`：按队列定时领取可处理的事件组，事务内 `MarkProcessing`、调用 `GetClaim` 拿到 `Send` 并发送，再写回 `Processing`
- `ApplyResultService.HandleResult`：按状态机把处理结果写回组状态
- `TimeoutService`：三类超时扫描——未到达序号、`Pending` 超时、`Processing` 超时
- `InitializeService`：从 `ConsumerGateway` 拉取订阅列表
- `cmd.App`：装配容器、应用服务、订阅网关、结果回写器和事件提交器，启动后台循环与 HTTP 服务
- `examples/`：`direct-local`、`http-local`、`direct-remote`、`http-remote` 四种发事件 × 消费者组合
- `MemoryRepo` + `MemoryTransactionManager`：内存版仓储和事务，测试全部基于它
- `MySQLRepo`：方法都还是 `panic("implement me")`

## 当前设计

### 事件组是投递和消费的最小单位

事件组是中间件读取、分发和消费者处理的最小单位。消费者拿到的是完整事件组，而不是组内单条事件。只有组出现结束标记并且 `Amount == EndSeq` 时，事件组才允许被读取；组内事件不会拆给两个消费者或两个处理流程。

```mermaid
stateDiagram-v2
    [*] --> Pending: 写入首个事件
    Pending --> Processing: 领取
    Pending --> Dead: 收集超时
    Processing --> Success: 消费成功
    Processing --> Failed: 消费失败，未到重试上限
    Processing --> Dead: 消费失败或超时，达到重试上限
    Failed --> Processing: 重新领取
    Failed --> Success: 迟到的成功结果
    Failed --> Failed: 再次失败
    Failed --> Dead: 达到重试上限
    Success --> [*]
    Dead --> [*]
```

`Success` 和 `Dead` 是终态，不可回退。`Failed` 可以重新进入 `Processing`，也可以被迟到的成功结果提升为 `Success`。

`EventGroup.ApplyResult` 负责判断迁移是否合法：`Success` 和 `Dead` 的迁移一律不可用；失败时 `Retry == maxRetry` 就进 `Dead`，否则进 `Failed` 并让 `Retry + 1`。`Result` 只带队列、组名和成功标记，`retry` 由聚合计算，不做按 `retry` 比较的条件更新。

### 领取和事务

项目不依赖 Go 进程内的全局锁来保证跨协程、跨实例的一致性。事件组的领取和状态更新交给数据库事务和行级排他锁。

当前应用层的接入方式是 `SubmitService.ScanAndSubmit`：为每个队列起一个协程，按 `scanInterval` 调 `Repository.FindClaimableGroup(queueID)`，拿到 `[]EventGroup` 后在事务里依次 `GetEventGroup`、`MarkProcessing`、`GetClaim` 取得发送函数并调用、`UpdateEventGroupState`。

`MemoryRepo` 只做单协程的候选筛选与组装，不模拟行锁。领取分两阶段：先普通查询筛出候选，再对每个候选组单独开事务处理，组与组互不影响。当前每个队列只有一个领取协程，第二阶段不需要加锁；多领取协程时再按组精确 `FOR UPDATE`。见 [ADR-0006](./docs/adr/0006-lock-group-state-when-selecting-candidate.md)。

错误按层归类：领域错误和仓储错误在产生处用 `fault.OpError{Op, Err, Retry}` 包装，`RetryAbility` 取 `RetryUnknown` / `RetryAllowed` / `RetryForbidden`。应用服务用 `errors.As` 读 `Retry`，可重试就记日志跳过，不可重试就结束当前循环。见 [ADR-0009](./docs/adr/0009-classify-retryable-errors.md)。

### 本地与远程的统一接入

三条对外边界各自抽象成接口，本地和远程两份实现都放在 `internal/infra/gateway`：

| 阶段 | 接口 | 本地实现 | 远程实现 |
| --- | --- | --- | --- |
| 发事件 | `port.EventSubmitter`（函数类型） | `NewLocalEventSubmitter`，直接写事件 | `NewRemoteEventSubmitter`，HTTP POST `/events` |
| 分发 | `port.ConsumerGateway` + `HandlerSubscription.Send` | `LocalSubscriptions`，直接函数调用 | `RemoteSubscriptions`，HTTP POST 到消费者 |
| 回写 | `port.ResultReporter` | `LocalResultReporter`，直接调 `HandleResult` | `RemoteResultReporter`，HTTP POST `/results` |

本地入口跳过 HTTP 和 `Router`，直接落到同一份本地业务逻辑；远程入口经过 `Router` 后也落到这份逻辑。`Router` 的 `POST /events` 固定使用本地写事件组件，不接收外部注入的 submitter，避免远程 submitter 向自己再发一次请求。

`cmd.App.Start(ctx, gateway, reporter, submitter)` 负责注入，启动方按部署方式选择实现。发事件和消费者是两条独立维度，组合出四个可运行示例：`examples/direct-local`、`examples/http-local`、`examples/direct-remote`、`examples/http-remote`。

完整决策见 [ADR-0014](./docs/adr/0014-unify-local-remote-interfaces.md)，装配过程见 [装配.md](./docs/装配.md)。

### 订阅规则与 Handler 路由

消费者不主动抢事件组，而是由中间件按订阅规则把事件组投递给匹配的 Handler。

- 每个 `HandlerSubscription` 由 `Rule`（`QueueIDs` 加一个正则）和 `Send`（`func(context.Context, []byte) error`）组成：本地是函数调用，远程是 HTTP POST
- 初始化时 `InitializeService` 通过 `ConsumerGateway` 收集全部订阅，运行期不再变化
- 运行期由 `EventGroup.GetClaim(subscriptions)` 按顺序匹配，返回第一个匹配的 `Send`

完整设计见 [ADR-0013](./docs/adr/0013-static-consumer-subscriptions.md)。消费者归属固定、重试不换消费者的结论见 [ADR-0003](./docs/adr/0003-sticky-consumer-for-group-retry.md)。

### 超时处理

超时有三条路径，都由 `TimeoutService` 扫描：

| 路径              | 判定                                             | 结果                                     |
| ----------------- | ------------------------------------------------ | ---------------------------------------- |
| 未到达序号        | `EventTimeoutDB` 中某个序号的截止时间已过        | `UnreachedTimeout` → `Dead`              |
| `Pending` 超时    | `State == Pending` 且长时间没有结束标记          | `PendingTimeout` → `Dead`                |
| `Processing` 超时 | `State == Processing` 且 `UpdateAt` 超过处理窗口 | `ProcessingTimeout` → `Failed` 或 `Dead` |

`EventTimeoutDB` 按组的序号位置计时：收到 `seq = n` 时，为 `1..n-1` 里还没有记录的序号建截止时间，已有记录不重新计时，`n` 本身标成 `Permanent`。收到结束事件时清掉 `seq > end_seq` 的计时记录。

### 消费端去重

去重缓存按逻辑消费者隔离。只要事件还在对应消费者的去重缓存里，重复投递就应该被拦截。目前这一条只在规约里建模，Go 实现还没有 `consumer_cache`。

### WAL 和批量落库

之前设计过“先写 WAL，再批量落库”。现在先不实现了，WAL 和攒批都作为后续的扩展点保留，等真正需要持久化和恢复时再补。当前写入直接落到 `events`、`event_state`、`event_timeout` 三张表。

## 架构

```mermaid
flowchart TB
    subgraph cmd[装配层]
        APP[cmd.App<br/>New / Start / Run]
    end

    subgraph app[应用服务]
        I[InitializeService]
        S[SubmitService<br/>ScanAndSubmit]
        A[ApplyResultService<br/>HandleResult]
        T[TimeoutService<br/>三类超时扫描]
    end

    subgraph port[domain/port 接口]
        R[Repository]
        TM[TransactionManager]
        CG[ConsumerGateway]
        RR[ResultReporter]
        ES[EventSubmitter]
        TI[Time]
    end

    subgraph infra[基础设施]
        M[MemoryRepo]
        MY[MySQLRepo 骨架]
        MT[MemoryTransactionManager]
        G1[LocalSubscriptions]
        G2[RemoteSubscriptions]
        G3[LocalResultReporter]
        G4[RemoteResultReporter]
        G5[LocalEventSubmitter]
        G6[RemoteEventSubmitter]
    end

    APP --> I
    APP --> S
    APP --> A
    APP --> T
    I --> CG
    S --> R
    S --> TM
    A --> R
    A --> TM
    T --> R
    T --> TM
    CG --> G1
    CG --> G2
    RR --> G3
    RR --> G4
    ES --> G5
    ES --> G6
    R --> M
    R --> MY
    TM --> MT
```

领域层在 `internal/domain/module`：`entity/event`、`entity/event_group` 是实体，`value/` 下是 `state`、`subscription`、`result`、`event_group_id`、`types` 这些值对象。`internal/fault` 放统一的错误包装。

## 规约状态

`spec/` 下是分层的 TLA+ 规约：

| 文件                                                      | 内容                                                                   |
| --------------------------------------------------------- | ---------------------------------------------------------------------- |
| [StateMachine.tla](./spec/StateMachine.tla)               | 单组核心状态机：状态迁移、重试次数、终态                               |
| [Database.tla](./spec/Database.tla)                       | 单组数据库行为，验证对核心状态机的精化                                 |
| [DatabaseWithTimeout.tla](./spec/DatabaseWithTimeout.tla) | 加入三种超时和计时表                                                   |
| [ConcurrentDatabase.tla](./spec/ConcurrentDatabase.tla)   | 并发执行：Writer / Reader / Scanner / Handler 的交错、组锁、提交与中止 |
| [Common.tla](./spec/Common.tla)                           | 公共定义                                                               |

核心状态机模型用 `state` 和 `retry` 记录状态与重试次数（`StateMachine.cfg` 把 `MAX_RETRY` 设为 3）。并发数据库模型用 `EVENT_MAX_NUM = 3`、`MAX_RETRY = 3`，通过 `AbortConstraint` 把中止次数限制在 10 以内；TLC 生成 21,748 个状态、6,688 个不同状态，深度 39，约 4 秒跑完。验证的性质包括互斥、重试上限、计时器、状态收敛，以及两层精化关系，见 [ADR-0012](./docs/adr/0012-complete-concurrent-database-formal-verification.md)。

在仓库根目录执行以下命令即可复现检查：

```bash
cd spec
java -cp ~/tla2tools.jar tlc2.TLC -config StateMachine.cfg StateMachine.tla
java -cp ~/tla2tools.jar tlc2.TLC -config ConcurrentDatabase.cfg ConcurrentDatabase.tla
```

### 历史规约

[归档目录](./spec/archive/) 保留了早期模型、检查配置和运行记录。[MQv2.tla](./spec/archive/MQv2.tla) 曾建模领取、网络缓冲区、消费者队列、超时和结果写回。[历史反例](./spec/archive/check_result2.txt) 展示了同一组先后发给 C1 和 C2 时，C2 看不到 C1 的去重记录，这也是固定消费者归属的设计由来。

```bash
cd spec/archive
java -cp ~/tla2tools.jar tlc2.TLC -deadlock -config common.cfg MQv2.tla
java -cp ~/tla2tools.jar tlc2.TLC -deadlock -simulate num=100000 -config simulation.cfg MQv2.tla
```

## 已确认的正确性目标

- 同一 `seq` 在同一个事件组内只存在一条，靠 `(queue_id, group_name, seq)` 唯一索引保证
- 同一事件组在领取和处理过程中不会被拆到多个流程
- 事件组内所有事件状态一致
- 成功和死信等终态不会被迟到的失败结果覆盖
- 事件组重试时保持初始化阶段确定的逻辑消费者归属
- 消费者入口可以通过按消费者隔离的缓存拦截重复投递

其中网络重复发送和缓存生命周期还需要正式加入实现后，才能完整验证。

## 已知限制

- `MySQLRepo` 的所有方法都还是 `panic`，持久化实现尚未开始
- 远程事件提交、订阅和回写都有示例实现（`examples/`），但远程生产者 / 消费者的正式代码不在本仓库，DTO 需要复制过去或拆成公共包
- 消费者去重（`consumer_cache`）只有规约，没有 Go 实现
- WAL、批量落库暂不实现，作为扩展点保留
- TLC 只验证了有限模型；`AbortConstraint` 是模型检查的约束，不代表实现里存在中止次数上限

## 目录

```text
.
├── README.md
├── cmd/                        装配入口（App：New / Start / Run / Close）
├── docs/
│   ├── adr/                   架构决策记录 ADR-0001 至 ADR-0014
│   ├── 装配.md                 装配时序图
│   ├── 时序图.md               当前消息处理时序
│   └── 设计决策与待确认事项.md
├── examples/                   四种发事件 × 消费者组合示例
├── internal/
│   ├── api/                    HTTP 路由
│   ├── app/                    应用服务：Initialize / Submit / ApplyResult / Timeout
│   ├── config/                 配置结构与加载
│   ├── container/              基础依赖装配
│   ├── dto/                    HTTP DTO
│   ├── domain/
│   │   ├── module/entity/      event、event_group
│   │   ├── module/value/       state、subscription、result 等值对象
│   │   └── port/               Repository、ConsumerGateway、EventSubmitter 等接口
│   ├── fault/                  OpError 与重试能力
│   └── infra/
│       ├── gateway/            本地 / 远程订阅、结果回写和事件提交
│       ├── logging/            slog 初始化
│       ├── primary_key/        主键生成
│       └── repository/         内存仓储、映射、错误，MySQL 骨架
└── spec/
    ├── Common.tla
    ├── StateMachine.tla          事件组核心状态机
    ├── StateMachine.cfg
    ├── Database.tla              单组数据库行为
    ├── Database.cfg
    ├── DatabaseWithTimeout.tla   超时与计时表
    ├── DatabaseWithTimeout.cfg
    ├── ConcurrentDatabase.tla    并发执行模型
    ├── ConcurrentDatabase.cfg
    └── archive/                  历史规约、配置和检查记录
```
