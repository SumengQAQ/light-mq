# ADR-0008 删除异常事件组表，改用唯一索引

## 状态

已接受。异常表、相关仓储接口、`EventGroup.IsValid` 和 `EventGroupIllegalError` 已经从代码中移除；`events` 上的 `(queue_id, group_name, seq)` 唯一索引留到 MySQL 实现时建立，内存仓储目前用遍历检查代替。

## 背景

写入单条事件时，有四类情况会被拒绝：

| 情况                                | 错误                     | 现状     |
| ----------------------------------- | ------------------------ | -------- |
| `message_id` 重复                   | `UniqueKeyConflictError` | 拒绝写入 |
| 同组 `seq` 重复                     | `UniqueKeyConflictError` | 拒绝写入 |
| 组已截止后又收到 `end = true`       | `DuplicateEndEventError` | 拒绝写入 |
| 截止后收到 `seq` 大于结束序号的事件 | `EventSeqOverflowError`  | 拒绝写入 |

这四类里，`seq` 重复原本被单独抬出来：写进一张异常表，读取候选时再反连接把整组排除。

这让处理方式分成了两套。同样是生产方发来的非法数据，`end` 重复直接丢，`seq` 超界直接丢，唯独 `seq` 重复要留档。而截止事件到达时还会主动清理 `seq` 大于结束序号的已存事件，这个动作同样没有留档。

异常表本身也不便宜：一套写入接口、一套批量接口、一套查询接口，候选查询多一次反连接，还要考虑这张表什么时候清理。

## 决策

删除异常表。四类拒绝统一处理：拒绝写入，返回错误，由调用方决定是否记录，不进入任何隔离流程。

组内 `seq` 的唯一性由数据库唯一索引 `(queue_id, group_name, seq)` 保证。重复事件在写入时被拒绝，先到先得，后到的丢弃。

`EventGroup.IsValid` 一并删除。它原本的作用是读取之后校验组内 `seq` 是否唯一，而唯一索引已经在写入端保证了这一点，读取端不必再验一遍。`EventGroupIllegalError` 是它专用的错误类型，一起删掉。

## 理由

`seq` 唯一是生产方的契约，不是中间件能兜住的东西。同一个组里出现两个相同偏移，说明生产方把同一条消息发了两遍。中间件既判断不出哪一条是对的，也没办法替它修补。

既然修不了，留档就没有意义。异常表里躺着一个组，没人能自动恢复它，也没有后续流程读它，只是把一行日志换了个地方存。

拒绝写入、让生产方自己看见错误，比中间件默默记下一个永远不可分发的组更直接。中间件的职责是投递，不是替生产方校验数据。

## 影响

- 持久化模型只保留 `events` 和 `event_state` 两张表。
- 仓储接口从六个方法收缩到四个：`FindClaimableGroup`、`AddNewEvent`、`UpdateEventGroupState`、`GetEventGroup`。
- 候选查询只看组状态表，不再反连接异常表，`event_state` 也不需要冲突标记列。
- 这类冲突只经过错误返回，是否记录取决于调用方。代价是没有可以事后按组查询的痕迹，运维看不到哪些组被丢弃过消息，只能靠生产方自己保证不重复发送。
- MySQL 实现要在 `events` 上建 `(queue_id, group_name, seq)` 唯一索引；内存仓储用遍历检查模拟，行为一致，代价是写入是线性扫描。

## 实施范围与差距

已完成：

- 删除异常表结构、`RecordAbnormal`、`RecordAbnormalWithBatch`、`GetDefinitelyAnomalousEventGroups`、`EventGroupIllegalError`、`EventGroup.IsValid`。
- 内存仓储的 `AddNewEvent` 在写入前检查 `message_id` 和 `(queue_id, group_name, seq)`，命中即返回 `UniqueKeyConflictError`。

待实现：

- MySQL 侧的 `(queue_id, group_name, seq)` 唯一索引。
- 写入时的事务边界和并发冲突处理。

## 与其他 ADR 的关系

### ADR-0007：聚合行为与仓储接口

ADR-0007 建立 `EventGroup` 聚合时，把 `IsValid` 列为聚合行为之一，并要求读取后调用它校验组内 `seq` 唯一。本决策删除了这个行为，仓储接口也随之从六个方法收缩到四个：

```
删除  RecordAbnormal
删除  RecordAbnormalWithBatch
删除  GetDefinitelyAnomalousEventGroups
删除  EventGroup.IsValid
保留  FindClaimableGroup
保留  AddNewEvent
保留  UpdateEventGroupState
保留  GetEventGroup
```

ADR-0007 中“组级状态由聚合持有、仓储负责在两张表之间映射”的部分不受影响，`MarkProcessing` 和 `ApplyResult` 保留。

### ADR-0004 与 ADR-0005：无需修改

ADR-0004 和 ADR-0005 里的边界判断都是开区间，即拒绝并清理 `seq > end_seq` 的事件。这与唯一索引配合，语义是完整的：

- `seq > end_seq` 由边界判断挡住，返回 `EventSeqOverflowError`
- `seq == end_seq` 由唯一键挡住，返回 `UniqueKeyConflictError`

两者分工不重叠，删除 `IsValid` 之后也不需要把边界判断扩到等号。ADR-0004 和 ADR-0005 的原有措辞可以直接沿用。

## 已知缺口

如果生产者在 `end=true` 事件到达之前，已经把结束序号用作普通事件，那么结束事件写入时会被唯一键挡住。这个组永远收不到结束标记，`Amount == EndSeq` 不会成立，也就不会被领取。

它只能等待收集窗口超时后整体进入 `Dead`。收集窗口超时目前尚未实现，因此这类组会在内存仓储里一直停在 `Pending`，直到实现补上。

## 四类拒绝的判定顺序

```mermaid
flowchart TB
    A["AddNewEvent"] --> B{"message_id 重复"}
    B -->|是| R["返回错误，不写入"]
    B -->|否| C{"同组 seq 重复"}
    C -->|是| R
    C -->|否| D{"组已截止且 end = true"}
    D -->|是| R
    D -->|否| E{"seq > 结束序号"}
    E -->|是| R
    E -->|否| F["写入事件"]
```

四条拒绝路径没有例外分支，都不写表、不留档。
