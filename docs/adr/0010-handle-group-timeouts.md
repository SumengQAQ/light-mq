# ADR-0010 以序号计时与组级锁定查询处理超时

## 状态

已接受。三种超时的筛选条件、计时依据和状态迁移已确定。内存仓储已提供三种候选查询，聚合也已有对应入口。仓储实现和测试仍在完善，数据库事务与应用服务编排待接入。

## 背景

收集阶段的两类超时需要不同的依据。较大序号已经到达时，应限制较小缺失位置的等待时间；如果已有序号全部到达但始终没有结束标记，还需要组级计时兜底。进入 `Processing` 后等待消费者结果则是第三类超时，消耗处理失败次数，不能与收集超时混用。

仓储负责判断计时是否到期，并检查当前组状态是否符合对应路径。真实数据库在锁定组状态行的查询中检查这些组状态条件，应用服务随后调用对应的聚合方法并写回。

## 决策

### 一、三类超时及当前参数

| 情况 | 计时依据与筛选条件 | 状态变化 | 当前范围 |
| --- | --- | --- | --- |
| 收集窗口到期仍未收齐 | `State == Pending`、`!(End && Amount == EndSeq)`，且 `UpdateAt` 超过 Pending 窗口 | `Pending → Dead` | 内存候选扫描和事件写入时的更新时间已实现 |
| 较大序号到达，较小序号仍缺失 | 序号记录不是 `Permanent` 且截止时间已过，加载组时限制仍处于收集阶段且未收齐 | `Pending → Dead` | 计时维护方法、候选扫描已写，数据库条件过滤待实现 |
| 消费者处理超时 | `State == Processing`，且本次领取进入 `Processing` 后达到处理窗口 | `Retry + 1 <= maxRetry` 时转 `Failed` 并增加 `Retry`，否则转 `Dead` | 聚合入口、内存候选过滤和状态写回时刷新 `UpdateAt` 已实现，领取事务编排待接入 |

当前配置为 `UnreachedTimeout = 30 秒`、`PendingTimeout = 1 分钟`、`ProcessingTimeout = 1 分钟`。成功插入新事件时更新组状态的 `Amount` 和 `UpdateAt`，随后为这次写入发现的缺失位置建立计时；两类计时以同一次成功写入为起点。因此 Pending 窗口大于缺失序号窗口时，尚未补齐的缺口会先达到超时截止时间，Pending 超时为所有未收齐的组兜底。后续新事件成功写入会再次刷新 `UpdateAt`，但已有缺口的截止时间不顺延，因此也不会把既有缺口的截止时间推到 Pending 截止时间之后。这里说明的是截止时间先后，具体由哪轮扫描执行状态迁移取决于扫描调度。

普通事件抢先占用结束事件的序号时，唯一键会拒绝后来的结束事件，组可能始终没有结束标记。这是 Pending 超时要解决的典型情况；当前查询并不判断是否真的发生了这种冲突，而是覆盖所有到期且尚未收齐的 `Pending` 组，包括已收到结束事件但仍有缺口的组。

### 二、用序号记录维护到达与等待

`EventTimeoutDB` 不再保存 `MessageID`，改为保存 `EventGroupIdentifier`、`Seq` 和 `Timeout`。它表达序号位置的到达状态与等待截止时间，同一组同一序号逻辑上应只有一条记录，数据库实现需要落实这项唯一性。

`EnableEventTimer` 计划紧接成功的 `AddNewEvent` 执行。收到序号 `n` 后：

- 对 `1..n-1`，只为没有计时记录的位置建立 `当前时间 + UnreachedTimeout`；已有截止时间保持不变，不因更大的新事件到达而顺延。
- 将序号 `n` 的记录设置为 `config.Permanent`；若已有等待记录则更新，否则新建。
- 保留已到达位置的记录，让后续较大序号到达时知道这些位置已经完成，不为它们重新启动计时。

`Permanent` 当前取 `time.Unix(0, 0)`，含义是“已经到达，不参与超时扫描”，不是一个实际到期时间。扫描必须同时判断 `Timeout != Permanent` 和 `Timeout.Before(now)`。

写入事件、更新组状态的 `Amount` 与 `UpdateAt`、维护序号计时记录属于同一次写入流程。真实数据库需要在一致的组级事务边界内完成，避免扫描器看到“事件已经到达但计时仍然过期”的中间状态。内存仓储的 `AddNewEvent` 通过 `CanGetNow` 初始化或刷新 `UpdateAt`，`EnableEventTimer` 也通过该接口为新缺口计算截止时间。应用服务的事务编排仍待接入。

### 三、按序号扫描，按事件组处理

缺失序号超时明确采用两个阶段：

1. 对超时表做普通读取，找出 `Timeout != Permanent` 且已过期的记录。任一缺口到期就将整组纳入超时候选，按组标识去重后每组处理一次。事件插入和计时记录的维护在同一事务中完成。扫描阶段不对超时表使用 `FOR UPDATE`、`FOR SHARE` 或其他锁定读取，避免时间范围扫描产生锁竞争、阻碍计时记录的写入。
2. 对候选对应的物化组状态行执行带条件的锁定查询。WHERE 同时包含组标识、`State = Pending` 和未收齐条件（`End = false` 或 `Amount != EndSeq`），查询目标只有组状态表，申请的排他锁也在组状态行上；不把超时表连接进锁定扫描。

候选只是先前普通读取发现的组名，并不授予处理资格。若查询需要等待其他事务的组锁，等待后按锁定读取看到的当前组状态匹配 WHERE；若组已经收齐、被领取或进入终态，则不返回该组，也不调用 `UnreachedTimeout`。

事件写入及计时记录维护、正常领取和超时处理共同通过物化组状态行互斥，锁持有到对应事务提交。这里禁止的是超时表的锁定扫描；维护超时记录的正常写入仍是事务内的数据修改操作。

组状态的锁定查询匹配成功后，应用服务调用 `UnreachedTimeout`，再由 `UpdateEventGroupState` 保存状态。聚合通过私有的 `markDead` 检查事件非空和状态迁移是否合法，写入 `Dead` 时保持 `Retry` 不变。原 `TimeoutBecauseUnreachedEvent` 已停用，超时资格由仓储负责。

### 四、Pending 超时按组状态筛选

`GetEventGroupsWhichPendingTimeout` 使用注入时钟的当前时间与超时窗口筛选 `Pending && !(End && Amount == EndSeq) && now - UpdateAt >= timeout`。MySQL 查询计划写成 `UpdateAt <= cutoff`，由应用侧计算 `cutoff = now - timeout`，避免在时间列上逐行做减法；索引及执行计划待数据库实现验证。

即使扫描条件已排除了可正常领取的组，状态判断和写回也必须在组级事务内互斥。否则扫描器读到旧候选之后，结束事件可能到达、组被领取甚至处理成功，扫描器却仍用旧状态写回 `Dead`。

组在锁定查询前已经收齐时，Pending 超时会跳过该组，正常领取可以继续。仅收到结束事件但仍有缺口时，组依然符合未收齐条件。写入刷新 `UpdateAt` 后，如果新一轮 Pending 窗口再次到期且组仍未收齐，Pending 超时仍可处理该组。

### 五、Processing 超时沿用处理失败规则

每次领取或重新领取进入 `Processing` 时，持锁写入状态并刷新 `UpdateAt`，从本次处理开始计时。到期扫描按 `State = Processing` 和 `UpdateAt <= now - ProcessingTimeout` 锁定组状态行。该查询按处理状态和时间筛选。

查询命中后，应用服务在同一事务内调用 `ProcessingTimeout(maxRetry)` 并写回组状态。它复用 `ApplyResult(false, maxRetry)`。若 `Retry + 1 <= maxRetry`，转为 `Failed` 并增加一次 `Retry`，后续可以重新领取。若超过上限，直接转为 `Dead`，沿用现有聚合实现保留原 `Retry`。处理结果写回使用同一组状态行互斥。例如成功结果先提交时，组已为 `Success`，超时查询按当前状态筛掉该组。

### 六、锁范围与扫描并发

当前方向是先用单个扫描协程执行超时清理，正常领取仍按 ADR-0006 使用候选锁定查询和 `SKIP LOCKED`。应用服务持有事务直至状态写回完成，提交后才释放锁。

代码注释提出 Pending 时间范围扫描可能因临键锁影响并发，这作为数据库实现时要验证的顾虑保留。实际锁范围受隔离级别、索引和执行计划影响；不能仅凭“有时间范围条件”断言只能一个协程清理，也不能因为正常领取不按 `UpdateAt` 查询就保证没有间隙锁。增加 WHERE 条件同样不等于保证完全不等待无关锁，需在 MySQL 实现时检查。

### 七、记录清理与共享组锁

已到达位置保留 `Permanent`，用于阻止后续重新计时；组进入终态后的整组计时清理仍待接入。首次结束边界建立时，已清理的超界事件所对应的序号计时如何同步清理，也需要落实，不能让边界之外的旧缺口持续触发该组。

超时表的普通读取与之后的组状态锁定查询之间允许发生正常写入或领取。因此，第一阶段的旧候选不能直接用于写回；第二阶段必须带 WHERE 取得当前仍处于收集阶段、尚未收齐的组。

正常领取先取得组锁时，超时处理不能并发修改该组；领取事务将状态写成 `Processing` 并提交后，超时查询即使继续执行，也因当前状态不再匹配而不返回该组。超时处理先匹配并持有组锁时，正常写入也不能插入其状态判断与写回之间。

数据库组锁持有到对应事务提交，不延伸到网络发送或消费者处理结束。候选扫描不锁超时表，不能描述成“锁定超时记录与组状态的一次联合查询”。

## 时序图

下面展示目标事务协议，不表示应用服务、数据库事务和清理逻辑已经实现。

### 一、乱序到达建立缺口，后续到达不延长原截止时间

```mermaid
sequenceDiagram
    participant P as 生产者
    participant A as 应用服务
    participant DB as 事件表与序号计时表

    P->>A: G 的 seq=3 到达
    A->>DB: 事务内 AddNewEvent 后 EnableEventTimer(G, 3)
    Note over A,DB: seq=1、2 首次建立截止时间 D；seq=3 标为 Permanent
    A->>DB: 提交
    P->>A: G 的 seq=5 到达
    A->>DB: 事务内写入并 EnableEventTimer(G, 5)
    Note over A,DB: seq=1、2 保留 D，seq=3 不变；seq=4 新计时，seq=5 为 Permanent
    A->>DB: 提交
    P->>A: G 的 seq=2 到达
    A->>DB: 写入并将 seq=2 改为 Permanent
    Note over A,DB: seq=1 的截止时间仍为 D
    A->>DB: 提交
```

### 二、缺口一直未补齐，整组进入死信

```mermaid
sequenceDiagram
    participant S as 缺口扫描协程
    participant A as 应用服务
    participant DB as 仓储与数据库
    participant G as 事件组聚合

    S->>DB: 普通读取超时表，筛选已过期且非 Permanent 的位置
    DB-->>S: 返回候选记录，不持有超时表扫描锁
    S->>A: 按组去重，处理候选 G
    A->>DB: 开启事务，仅按组标识及 Pending 未收齐条件锁定查询组状态表
    DB-->>A: 条件匹配，返回 G，事务持有 G 的组状态行锁
    Note over A,DB: WHERE 已确认当前处理条件，直接执行状态迁移
    A->>G: UnreachedTimeout
    G-->>A: 返回 Dead 聚合，Retry 不变
    A->>DB: UpdateEventGroupState
    A->>DB: 清理 G 的计时记录并提交（清理待实现）
```

### 三、扫描后先补齐，正常领取继续执行

```mermaid
sequenceDiagram
    participant S as 缺口扫描协程
    participant W as 写入应用服务
    participant DB as 仓储与数据库
    participant R as 领取应用服务

    S->>DB: 普通读取超时表，取得候选 G，不加锁
    W->>DB: 先取得 G 的组锁，补齐最后一个缺口并更新计时记录
    W->>DB: 提交，G 已收齐
    R->>DB: 候选锁定查询取得 G 的组状态行锁
    S->>DB: 仅查询组状态表，带 Pending 未收齐条件申请 G 的排他锁
    Note over S,DB: 等待正常领取事务释放 G 的组锁
    R->>DB: 保存 Processing 并提交，释放组锁
    DB-->>S: 按当前数据匹配 WHERE，不满足 Pending，不返回 G
    Note over S: 没匹配到就不处理，无需调用聚合复核
    Note over R: 领取事务提交后发送事件组

```

### 四、事件组补齐与 Pending 超时竞争

```mermaid
sequenceDiagram
    participant W as 写入应用服务
    participant DB as 仓储与数据库
    participant S as Pending 超时应用服务
    participant R as 领取应用服务

    alt 事件组先收齐
        W->>DB: 取得组锁，写入最后缺失的事件，组已收齐
        W->>DB: 提交
        S->>DB: 按 Pending、未收齐、UpdateAt 截止值锁定查询
        DB-->>S: G 不再匹配，不处理
        R->>DB: 正常领取已收齐的组
        Note over R,DB: 仅收到结束事件而仍有缺口的组，仍受 Pending 超时约束
    else Pending 超时先锁定并提交
        S->>DB: 条件匹配，取得 G 的组状态锁
        S->>S: PendingTimeout
        S->>DB: 保存 Dead 并提交
        W->>DB: 后到的结束事件不能恢复 G 的终态
        Note over W,DB: 终态组后续写入如何拒绝或处置仍待接入
    end
```

### 五、普通事件占用结束序号，没有缺口也需要兜底

```mermaid
sequenceDiagram
    participant P as 生产者
    participant A as 应用服务
    participant DB as 仓储与数据库
    participant S as Pending 超时应用服务

    P->>A: seq=1、2、3 普通事件均到达
    A->>DB: 写入，位置均标为 Permanent，End=false
    P->>A: seq=3、end=true 到达
    A->>DB: 尝试写入相同组相同 seq
    DB-->>A: UniqueKeyConflictError，不修改结束标记
    Note over A,DB: 缺口扫描无候选，正常领取也无候选
    S->>DB: Pending 窗口到期后按未收齐条件锁定查询
    DB-->>S: 返回 G
    S->>S: PendingTimeout
    S->>DB: 保存 Dead 并提交
```

### 六、超时表普通读取，组状态锁定查询

```mermaid
sequenceDiagram
    participant S as 缺口超时应用服务
    participant T as 超时表
    participant GS as 物化组状态行
    participant R as 正常领取应用服务

    S->>T: 普通读取已过期且非 Permanent 的记录
    T-->>S: 返回候选 G，不为扫描加锁
    Note over S,T: 后续不对超时表执行锁定读取
    alt 正常领取先持有 G 的组锁
        R->>GS: 领取查询匹配，取得 G 的排他锁
        S->>GS: 按 G、Pending 且未收齐条件申请排他锁
        Note over S,GS: 等待 G 的组状态行锁
        R->>GS: 写入 Processing 并提交
        GS-->>S: 当前 WHERE 不匹配，不返回 G
        Note over S: 不执行 UnreachedTimeout，也不写回状态
    else 超时查询先匹配并取得组锁
        S->>GS: WHERE 匹配 Pending 且未收齐，取得排他锁
        GS-->>S: 返回当前事件组
        S->>S: UnreachedTimeout
        S->>GS: 保存 Dead 并提交
        Note over R,GS: 正常领取不能把该终态组再改成 Processing
    end
```

### 七、Processing 超时按重试上限处理

```mermaid
sequenceDiagram
    participant R as 领取应用服务
    participant S as 处理超时应用服务
    participant DB as 仓储与数据库
    participant G as 事件组聚合

    R->>DB: 写入 Processing 和本次领取时间，提交后投递
    S->>DB: 按 Processing 与截止时间锁定查询组状态行
    alt 当前状态和时间满足条件
        DB-->>S: 返回事件组并持有组锁
        S->>G: ProcessingTimeout(maxRetry)
        alt 本次失败未超过重试上限
            G-->>S: 返回 Failed，Retry 加一
        else 本次失败超过重试上限
            G-->>S: 返回 Dead，Retry 保持原值
        end
        S->>DB: 保存状态并提交
    else 结果已先落库，当前条件不匹配
        DB-->>S: 查询未返回该组
    end
```

## 当前实现与差距

- 聚合已提供 `UnreachedTimeout`、`PendingTimeout` 和 `ProcessingTimeout`。两条收集超时共用 `markDead`，处理超时复用失败结果的状态迁移。
- 三个扫描入口以及 `AddNewEvent`、`EnableEventTimer` 和 `UpdateEventGroupState` 都通过 `CanGetNow` 取时间，测试可以注入时钟控制到期判断和时间写入。
- 内存缺口扫描按到期记录选出事件组，排除 `Permanent` 并按组去重后加载整组。MySQL 的两阶段查询与组锁仍待实现。
- `UpdateEventGroupState` 写回状态时会将 `UpdateAt` 刷新为注入时钟的当前时间。领取或重新领取将 `Processing` 写回后，处理超时以这次写回时间为起点。
- 应用服务的事务编排、计时记录清理与数据库并发验证仍待完成。

## 验证状态

按本次开发反馈，目前已有测试通过。仓储测试正在重写，目前已改写领取和事件写入的部分用例，三条超时路径的仓储测试仍待补齐。
