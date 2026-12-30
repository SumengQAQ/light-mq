# ADR-0015：取消事件入口与结果回写的装配注入，允许本地和远程混用

## 状态

已接受。替代 ADR-0014 中关于 `App.Submitter`、`App.Reporter` 注入以及本地/远程必须成对选择的决策。

## 背景

ADR-0014 为了统一本地和远程入口，把 submitter、reporter 作为参数传给 `cmd.App.Start` 并保存到 `App` 上，同时为本地实现包了一层 `LocalEventSubmitter` / `LocalResultReporter`。

实际使用下来这是不必要的：

- 本地发事件本来就是直接调用应用服务，远程发事件只是在进入 `Router` 后调用同一个应用服务。
- 本地消费者回写结果本来就是直接调用 `ApplyResultService.HandleResult`，远程消费者只是通过 HTTP 请求 `/results` 后调用同一个方法。
- 分发用的 `HandlerSubscription.Send` 本地和远程签名相同，没有必要强制消费者整体选本地或整体选远程。

## 决策

### 一、发事件不注入 submitter

- 本地：生产者直接调用 `SubmitService.AddEvent`。
- 远程：`gateway.RemoteClient` 的 `AddEvent` 与 `SubmitService.AddEvent` 签名一致，内部 POST `/events`；`Router.AddEvent` 收到后调用 `SubmitService.AddEvent`。
- 不再把 submitter 存入 `App`，`Start` 也不接收 submitter。

### 二、结果回写不注入 reporter

- 本地消费者直接调用 `ApplyResultService.HandleResult`。
- 远程消费者使用 `gateway.RemoteClient` 的 `HandleResult`（与 `ApplyResultService.HandleResult` 签名一致），内部 POST `/results`；`Router.HandleResult` 再调用 `ApplyResultService.HandleResult`。
- 删除 `LocalResultReporter` 和 `App.Reporter`。

### 三、订阅网关可混合传入

- 本地消费者自己声明 `HandlerSubscription`；远程消费者的订阅通过 `ConsumerGateway` 初始化时拉取。
- `cmd.App.Start(ctx, gateways ...port.ConsumerGateway)` 接收一个或多个网关，收集时直接合并订阅列表。
- 因此同一个中间件可以同时接收本地和远程的订阅，也可以同时处理本地和远程的结果回写。

### 四、Router 依赖应用服务

`Router` 直接持有 `*app.SubmitService` 和 `*app.ApplyResultService`，不再接收注入的 `port.EventSubmitter`。

## 影响

- 删除 `App.Submitter`、`App.Reporter`、`Start` 的 reporter/submitter 参数。
- 删除 `gateway.LocalEventSubmitter`、`gateway.LocalResultReporter`。
- 本地生产者直接调用 `SubmitService.AddEvent`；本地消费者直接持有 `*app.ApplyResultService`。
- 四个 examples 更新为直接调用应用服务；本地/远程订阅可以一起传给 `Start`。
