# ADR-0006 两阶段领取：先筛选候选，再逐组处理

## 状态

实施中。应用服务已经按两阶段编排领取：`FindClaimableGroupID` 只筛选候选，再对每个候选组单独开事务处理。当前每个队列只有一个领取协程，第二阶段不需要加锁；多领取协程下的精确加锁和 MySQL 实现尚未完成。

## 背景

可领取的事件组必须处于 `Pending` 或 `Failed`，已有结束标记，且 `Amount == EndSeq`。组状态表是组级状态、重试次数和完整性信息的物化记录，也是数据库中同一事件组的互斥点。

曾经考虑在候选查询里直接用 `FOR UPDATE SKIP LOCKED`，把筛选和加锁合成一步。现在不这么做，有两个原因：

- 每个候选组要单独一个事务。候选查询如果直接锁行，锁住的候选组会共享同一个事务；一个组失败回滚会连累其他组，锁也要一直持有到所有候选都处理完。
- 当前每个队列只有一个领取协程，没有第二个领取者来抢，第二阶段根本不需要锁。

所以拆成两阶段：先查候选（不锁），再逐组处理。加锁留给以后多领取协程时再做。

## 决策

### 一、第一阶段：只筛选候选

`FindClaimableGroupID` 按 `queue_id` 做普通查询，找出满足可领取条件的组，返回 `[]EventGroupID`。这一步不加锁，拿到的只是“可能可领取”的候选。没有候选时返回 `ErrUnavailable`（`RetryAllowed`）。

### 二、第二阶段：每个组单独一个事务

应用服务对每个候选组单独发起一个事务（`TransactionManager.WithinTransaction`）：

1. `GetEventGroup` 读取当前组
2. `EventGroup.MarkProcessing` 校验状态迁移
3. `UpdateEventGroupState` 写回 `Processing`

当前每个队列只有一个领取协程（`SubmitService.ScanAndSubmit` 按队列各起一个），同一队列没有第二个领取者和它争；不同队列的候选按 `queue_id` 隔开，互不相交。所以这一步就是普通事务，不需要显式加锁。

```sql
-- 第一阶段：普通查询筛选候选，不加锁
SELECT queue_id, group_name
FROM event_state
WHERE queue_id = ?
  AND state IN ('Pending', 'Failed')
  AND `end` = 1
  AND amount = end_seq
ORDER BY group_name;

-- 第二阶段：每个候选组单独一个事务
START TRANSACTION;

SELECT queue_id, group_name, amount, state, retry, `end`, end_seq
FROM event_state
WHERE queue_id = ? AND group_name = ?;
-- 单领取协程下不需要 FOR UPDATE；多领取协程时这里改成 FOR UPDATE

UPDATE event_state
SET state = 'Processing', update_at = CURRENT_TIMESTAMP
WHERE queue_id = ? AND group_name = ?;

COMMIT;
```

### 以后多个领取协程时

如果以后同一个队列也要多个领取协程并行领取，第二阶段再加锁：按 `(queue_id, group_name)` 精确 `SELECT ... FOR UPDATE` 锁定这一组的状态行，锁住后确认状态仍可领取再迁移。

第一阶段依然不加锁。多个领取协程可能拿到同一批候选；第二阶段加锁后，后到的协程会等锁，拿到锁时状态已经不是 `Pending` 或 `Failed`，`MarkProcessing` 返回 `ErrInvalidStateTransition`，跳过这一组。

`SKIP LOCKED` 用不上：锁是按组精确的，等锁只等一个组。读取事件时也不逐行 `SKIP LOCKED`，否则可能读到半个组。

```mermaid
sequenceDiagram
    participant A1 as 领取协程一
    participant A2 as 领取协程二
    participant DB as MySQL

    Note over A1,A2: 第一阶段：普通查询筛选候选（不加锁）
    A1->>DB: 查询可领取组
    DB-->>A1: [G, H]
    A2->>DB: 查询可领取组
    DB-->>A2: [G, H]

    Note over A1,A2: 第二阶段：每个组单独一个事务（多协程时加 FOR UPDATE）
    A1->>DB: BEGIN，SELECT G ... FOR UPDATE
    DB-->>A1: 拿到 G 的状态行锁
    A2->>DB: BEGIN，SELECT G ... FOR UPDATE
    Note over A2: 等 A1 提交
    A1->>A1: G.MarkProcessing()
    A1->>DB: UPDATE G → Processing，COMMIT
    DB-->>A2: 拿到锁，读到 state = Processing
    A2->>A2: MarkProcessing() 失败，跳过 G
    A2->>DB: ROLLBACK
```

## 当前实现与待完成事项

- `DistributeService.scanAndDistribute` 按两阶段实现：`FindClaimableGroupID` 返回候选 ID，再对每个组 `WithinTransaction`：`GetEventGroup → MarkProcessing → UpdateEventGroupState`，事务里没有显式锁。
- 组处理失败且错误可重试（`RetryAllowed`）时记日志继续下一个组；其余错误让循环返回。
- 内存仓储不做锁模拟，也不模拟等待。
- 多领取协程的精确加锁、MySQL 事务实现和并发验证待实现。
