# ADR-0009 由应用服务层定义重试语义

## 状态

实施中。错误体系正在做铺垫：三层错误已经拆分归类，应用服务层的 `EventServiceError` 骨架已建立。重试语义本身还没有定稿，当前只是占位。

## 背景

是否重试取决于一次应用服务操作的语义。同一个领域或基础设施错误，在不同用例里未必有相同的重试意义：应用服务知道自己正在执行什么操作、在哪个上下文中收到错误，也知道再次执行该用例是否合理。

应用服务与领域服务之间可能是多对多关系。领域服务可能被多个应用服务复用，而不同应用服务对同一领域操作的失败处理要求可能不同；若在领域错误或仓储错误本身固定重试属性，就会把用例层才能作出的决定下沉到不拥有该语义的层次。

## 曾考虑但撤回的方案

先在领域层定义 `CanDistinguishRetryable`，再让每种领域错误和仓储错误分别实现 `Retryable()`。这个方案已经撤回，原因有二：

1. `Retryable()` 分散在各错误结构体上时，调用方只对最外层错误做类型断言，会在 `fmt.Errorf` 包装后找不到内层方法。
2. 包装错误之间可能对重试给出不同结论，合并错误链会把不同层次的判断混在一起。

## 决策

重试分类接口放在应用服务层，由应用服务错误表达当前用例的重试语义。领域错误和基础设施错误只表达各自层次的事实，不实现重试接口；应用服务根据所处用例决定如何构造应用服务错误，再返回给路由层。

应用服务层负责构造带有稳定重试结论的错误。普通 `fmt.Errorf("...: %w", err)` 包装可以用于添加上下文并保留错误链，路由层通过 `errors.As` 查找应用服务错误及其重试结论。禁止重复包装应用服务错误结构体，以免外层结构体掩盖最初始的业务错误。

## 错误分层

这次调整把错误按层归了类。每层只表达自己的事实，不再共享一个领域层的统一底链。

### 领域层

| 包                   | 错误                            | 语义                                 |
| -------------------- | ------------------------------- | ------------------------------------ |
| `entity/event`       | `ErrInvalidSequence`            | 构造事件时 `seq <= 0`                |
| `entity/event`       | `ErrEventSequenceAlreadyExists` | 同组 `seq` 重复，已定义，尚未接入    |
| `entity/event`       | `ErrEventSeqExceedsEnd`         | `seq` 超过结束序号，已定义，尚未接入 |
| `entity/event_group` | `ErrNoEventsInGroup`            | 构造聚合时事件为空                   |
| `value/state`        | `ErrStateTransfer`              | 状态迁移不在矩阵内                   |

原来的 `domain.Error` 底链已删除。各包的领域错误不再挂在一个共享根上，也没有实现 `Unwrap()`。

### 基础设施层

`repository/errors.go` 里的具体错误：

```
UniqueKeyConflictError      message_id 或 (queue_id, group_name, seq) 唯一键冲突
EventSeqOverflowError       seq 超过结束序号
DuplicateEndEventError      已截止后又写入 end
EventStateNotFoundError     组状态行不存在
DataChangedError            读取后状态被并发修改
NoEventGroupAvailableError  当前没有可领取的组
```

这些错误目前各自 `Unwrap()` 到一个 `repository.Error` 根错误。这个根错误不打算保留，只是还没来得及删。仓储错误只表达持久化层的事实，不对业务做解释，业务解释权在应用服务层。

### 应用服务层

```go
type CanDistinguishRetryable interface {
    Retryable() bool
}

type EventServiceError struct {
    retryAble bool
    Msg       string
    Err       error
}
```

`EventServiceError` 套在底层错误外面，`Unwrap()` 返回底层错误，`Retryable()` 返回构造时定下的固定字段。

## 重试语义（待研判）

还没有定稿。现在 `EventService.AddEvent` 里只有 `context.Canceled` 和 `context.DeadlineExceeded` 判为可重试，其余一律不可重试；代码注释写的是“可能还有别的，目前没考虑到”。这只是占位，不是结论。

需要综合研判的至少包括：

- 领域层的参数校验错误、状态迁移错误按语义应当不可重试，但还没有逐个确认
- 仓储层的 `UniqueKeyConflictError`、`DataChangedError`、`NoEventGroupAvailableError` 各自归到哪边
- 事务中止、锁超时这类数据库错误怎么归
- 上下文取消和超时是否一律可重试

## 已知缺口

- 测试没有使用 `NewEvent`、`NewEventGroup`，直接字面量构造 `Event`、`EventGroup`，绕过了创建实体时的校验，`ErrInvalidSequence`、`ErrNoEventsInGroup` 的错误路径没有测试覆盖。
- 各个错误只做了整理归类，还没适配好。`ErrEventSequenceAlreadyExists`、`ErrEventSeqExceedsEnd` 定义后没有使用；`AddEvent` 里 `NewEvent` 失败时直接 `return err`，还没有包装成 `EventServiceError`。
- 仓储错误还是原来的结构体，还挂着 `repository.Error` 这个根错误。根错误不打算保留，只是还没来得及删，各个错误也还没按新的语义适配。
- 路由层通过 `errors.As` 查找 `CanDistinguishRetryable` 并读取重试结论，还没实现。
- 应用服务层的其他用例还没开始写。

## 影响

- 新增应用服务错误时需要明确其重试语义；领域错误和仓储错误不再逐个添加 `Retryable()`。
- 可用 `fmt.Errorf` 与 `%w` 添加上下文并保留底层原因；路由层用 `errors.As` 从包装链中查找应用服务错误。
- 不要重复包装应用服务错误结构体；退避、次数上限、上下文取消和调度策略仍由路由层负责。

## 错误传播示意

```mermaid
flowchart LR
    I[基础设施错误] --> A[应用服务按用例构造错误]
    D[领域错误] --> A
    A --> W[可用 fmt.Errorf 与 %w 添加上下文]
    W --> R[路由层用 errors.As 查找应用服务错误]
    R -->|可重试| RT[按路由策略重试]
    R -->|不可重试| STOP[返回错误]
```
