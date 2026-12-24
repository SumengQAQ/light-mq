# light-mq

一个按事件组投递和消费的轻量消息队列实验项目。项目目前处于设计和规约持续收敛阶段，README 只描述已经确认的架构方向；Go 实现与规约的覆盖范围仍有差异。

## 项目想解决什么问题

light-mq 主要用来研究三个问题：事件组如何落到消息队列的状态机和表结构中，消费者如何在重复投递时保持幂等，以及多个协程和多个消费者同时操作同一事件组时，如何避免状态被旧结果覆盖。

项目使用 TLA+ 检查有限模型中的动作交错，用来发现状态机和并发时序中的反例。TLA+ 不是代码生成器，也不能替代真实数据库、网络和进程故障测试。

## 当前设计

### 事件组是投递和消费的最小单位

事件组是中间件读取、分发和消费者处理的最小单位，消费者拿到的是完整事件组，而不是组内单条事件。只有组出现结束标记并且满足实现侧的完整性判断后，事件组才允许被读取；组内事件不会被拆到两个消费者或两个处理流程中。

事件组的状态流转如下：

```mermaid
stateDiagram-v2
    [*] --> Pending: 入队并落库
    Pending --> Processing: 第一次分发
    Failed --> Processing: 失败重试
    Failed --> Success: 延迟的成功结果到达
    Failed --> Dead: 本次失败将超过最大重试次数
    Processing --> Success: 消费成功
    Processing --> Failed: 消费失败
    Processing --> Dead: 超时或重试达到上限
    Success --> [*]
    Dead --> [*]
```

`Success` 和 `Dead` 都是不可回退的终态；`Failed` 可以重新进入 `Processing`，也可以根据返回结果迁移到 `Success` 或 `Dead`。例如消费者处理超时后，状态已经从 `Processing` 改为 `Failed`，但原处理流程仍可能稍后返回成功；此时 `EventGroup.ApplyResult` 允许 `Failed → Success`，成功优先于尚未终结的失败状态。若这次失败会使 `Retry + 1 > maxRetry`，`ApplyResult` 就将 `Failed` 转为 `Dead`；一旦进入 `Dead`，后续成功也不能覆盖它。`Result` 只携带队列、组名和成功/失败标记，`retry` 由聚合根据当前状态计算，不通过比较结果携带的重试次数做条件更新。

### 领取和分发使用数据库临界区

项目不依赖 Go 进程内的全局锁来保证跨协程、跨实例的一致性。事件组的领取和第一次分发由数据库事务以及行级排他锁保护，归档的 v2 规约中的 `in_reading` 只是对“某个协程已经领取、尚未完成分发提交”这段临界区的抽象。

旧设计中的 `before` 和 `after` 已经移除。当前模型把“领取事件组”“将状态改成 `Processing`”以及“放入网络缓冲区”合并到分发临界区中，避免引入与真实事务边界不一致的中间状态。具体背景见 [ADR-0002](./docs/adr/0002-replace-before-after-with-in-reading.md)。

### 事件组绑定固定的逻辑消费者

消费者注册的是稳定的逻辑消费者身份，中间件不负责把同一个事件组在消费者之间迁移，也不负责替消费者内部的实例做负载均衡。

系统初始化时就为每个事件组固定一个逻辑消费者；之后无论第一次分发还是进入 `Failed` 后重试，都只能发送给这个固定消费者。消费者自身可以把这个逻辑消费者分配给不同实例，但这属于消费者侧的负载均衡职责。

这个设计已经通过 [ADR-0003](./docs/adr/0003-sticky-consumer-for-group-retry.md) 确认。归档的 v2 规约已经用不变的 `dispatch[(queue, group)]` 映射实现固定消费者归属。生产实现可以把它落成持久化的 `consumer_owner` 字段，但这属于规约抽象之外的工程落地方式。

### 消费端去重

去重缓存按逻辑消费者隔离。只要事件 uid 仍然保留在对应消费者的去重缓存中，重复投递就应该被拦截；因此同一个事件组的重试必须回到原消费者，否则原消费者的去重记录无法保护新的消费者。

去重缓存的清理时机、容量控制和长期生命周期仍未最终确定。当前设计不把“失败就立即删除去重记录”作为稳定结论，因为这会重新允许失败后的重复投递进入处理流程。

### WAL 和批量落库

入队和消费结果先写入 WAL，再由后台批量写入数据库，以减少高并发下的小事务数量。处理结果由 `EventGroup.ApplyResult` 根据读出的组状态和重试次数计算，仓储再把组级状态写回 `event_state`；设计上由数据库事务和组状态行锁串行化读取与写回，`retry` 不作为结果更新的条件。当前 Go 仓储仍是内存版本，MySQL 事务实现尚未完成。

## 架构概览

```mermaid
flowchart LR
    P["Producer"] --> F["file[q]<br/>入队 WAL"]
    F -->|批量落库| T["table[q]<br/>事件组状态"]

    T -->|按完整事件组读取| R["in_reading[g]<br/>领取临界区"]
    R -->|事务内改 Processing<br/>使用固定消费者归属| NB["network_buffer[c]"]

    NB -->|网络到达| CQ["consumer_queue[c]"]
    CQ -->|消费者入口去重| FB["func_buffer[c]<br/>正在处理"]
    FB -->|处理结果| RF["return_file[q]<br/>返回 WAL"]
    RF -->|ApplyResult 后批量写回 event_state| T

    T -->|Pending 超时| D["Dead"]
    T -->|Processing 超时| X["Failed 或 Dead"]
```

网络发送、网络到达和消费者开始处理被拆成独立阶段，用来表达传输乱序和处理乱序。真实系统还需要处理进程崩溃、网络重复发送、返回结果乱序以及超时扫描与正常返回同时发生的情况。

## 规约状态

当前的 [StateMachine.tla](./spec/StateMachine.tla) 只描述单个事件组的核心状态机。模型用 `stateDB` 和 `retry` 记录状态与重试次数。`TransferTo` 只改变状态，`ApplyResult(FALSE)` 在重试次数未达上限且允许进入 `Failed` 时才将计数加一。

[StateMachine.cfg](./spec/StateMachine.cfg) 将 `MAX_RETRY` 设为 3。TLC 穷举了 17 个不同状态，检查了重试次数上界，并在规约声明的弱公平性假设下验证了事件组最终离开 `Pending`、进入终态且不再离开。该检查尚未验证具体投递流程对核心状态机的精化关系，也没有覆盖 Go 实现。

在仓库根目录执行以下命令即可复现检查。

```bash
cd spec
java -cp ~/tla2tools.jar tlc2.TLC -config StateMachine.cfg StateMachine.tla
```

### 历史规约

[归档目录](./spec/archive/) 保留了早期模型、检查配置和运行记录。[MQv2.tla](./spec/archive/MQv2.tla) 曾建模领取、网络缓冲区、消费者队列、超时和结果写回。[历史反例](./spec/archive/check_result2.txt) 展示了同一组先后发给 C1 和 C2 时，C2 无法看到 C1 的去重记录。这也是固定消费者归属的设计由来。

如需复现 v2 的检查，从仓库根目录进入归档目录。第一条 Java 命令运行小规模穷举，第二条运行 `MAX_UID = 3`、`MAX_RETRY = 2` 的仿真。该配置曾通过 100000 条轨迹的仿真，未做完整穷举。

```bash
cd spec/archive
java -cp ~/tla2tools.jar tlc2.TLC -deadlock -config common.cfg MQv2.tla
java -cp ~/tla2tools.jar tlc2.TLC -deadlock -simulate num=100000 -config simulation.cfg MQv2.tla
```

## 已确认的正确性目标

- 同一 uid 不重复进入数据库主表。
- 同一事件组在领取和处理过程中不会被拆分到多个流程。
- 事件组状态在同一组内保持一致。
- 成功和死信等终态不会被迟到的失败结果覆盖。
- 事件组重试时保持初始化阶段确定的逻辑消费者归属。
- 消费者入口可以通过按消费者隔离的缓存拦截重复投递。

其中网络重复发送和缓存生命周期还需要正式加入规约或实现后，才能进行完整验证。归档的 v2 模型用 `dispatch` 映射表示固定消费者归属。

## 已知限制

- 当前只考虑单机和有限模型，没有建模集群、副本、分布式时钟和跨机房故障。
- 事件组完整性在归档的 v2 规约中主要用结束标记抽象；真实实现还需要根据序号连续性和结束后的序号拒绝规则判断是否完整。
- 当前规约没有完整建模消费者处理耗时、网络重复发送和返回消息乱序。
- 消费者逻辑身份与消费者实例身份的映射属于消费者侧职责，当前中间件不提供实例级故障转移。
- Go 实现、核心状态机规约和 ADR 仍在逐步对齐，运行结果应以对应版本的规约和配置文件为准。

## 目录

```text
.
├── README.md
├── docs/
│   ├── adr/                 架构决策记录 ADR-0001 至 ADR-0007
│   ├── 时序图.md             当前消息处理时序
│   └── 设计决策与待确认事项.md
├── internal/
│   ├── config/              运行配置
│   ├── domain/              Event、EventGroup 与领域状态机
│   └── infra/repository/    内存仓储及持久化映射
└── spec/
    ├── StateMachine.tla      事件组核心状态机
    ├── StateMachine.cfg      状态机检查配置
    └── archive/              历史规约、配置和检查记录
```
