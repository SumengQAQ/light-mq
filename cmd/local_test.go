package cmd_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/cmd"
	"github.com/SumengQAQ/light-mq/internal/app"
	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/infra/gateway"
	"github.com/SumengQAQ/light-mq/internal/infra/repository"
)

// localMockTime 是假时钟：业务时间只由测试推进，
// 后台 ticker 仍然用真实时间驱动。
type localMockTime struct {
	mu  sync.Mutex
	now time.Time
}

func newLocalMockTime() *localMockTime {
	return &localMockTime{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (m *localMockTime) Now() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.now
}

func (m *localMockTime) Sleep(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = m.now.Add(d)
}

func (m *localMockTime) Advance(d time.Duration) {
	m.Sleep(d)
}

type localFakePrimaryKey struct {
	mu sync.Mutex
	n  int
}

func (f *localFakePrimaryKey) Get() types.EventID {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n++
	return types.EventID(fmt.Sprintf("event-%d", f.n))
}

// localConsumer 是本地消费者：接收事件组并记录下来，
// 由测试决定什么时候直接调用 ApplyResultService.HandleResult 回写结果。
type localConsumer struct {
	applyResultService *app.ApplyResultService
	rule               subscription.Rule
	received           chan event_group.EventGroup
}

func newLocalConsumer(applyResultService *app.ApplyResultService, queueID types.QueueID, pattern string) *localConsumer {
	return &localConsumer{
		applyResultService: applyResultService,
		rule: subscription.Rule{
			QueueIDs: []types.QueueID{queueID},
			Regexp:   regexp.MustCompile(pattern),
		},
		received: make(chan event_group.EventGroup, 16),
	}
}

func (c *localConsumer) Subscription() []subscription.HandlerSubscription {
	return []subscription.HandlerSubscription{
		{
			Rule: c.rule,
			Send: c.send,
		},
	}
}

func (c *localConsumer) send(ctx context.Context, data []byte) error {
	var group event_group.EventGroup
	if err := json.Unmarshal(data, &group); err != nil {
		return err
	}
	c.received <- group
	return nil
}

func (c *localConsumer) report(
	ctx context.Context,
	id event_group_id.EventGroupID,
	success bool,
) (state.State, error) {
	return c.applyResultService.HandleResult(ctx, result.Result{
		EventGroupID: id,
		Success:      success,
	})
}

func (c *localConsumer) next(t *testing.T) event_group.EventGroup {
	t.Helper()
	select {
	case group := <-c.received:
		return group
	case <-time.After(2 * time.Second):
		t.Fatal("等待本地消费者收到事件组超时")
		return event_group.EventGroup{}
	}
}

func (c *localConsumer) expectNoDelivery(t *testing.T, wait time.Duration) {
	t.Helper()
	select {
	case group := <-c.received:
		t.Fatalf("不应收到事件组 %q，实际收到 %+v", group.GroupName, group)
	case <-time.After(wait):
	}
}

// localHarness 是“本地到本地”的测试夹具：
// 本地 Producer 直接调 SubmitService.AddEvent，本地消费者直接调 ApplyResultService。
//
// 内存仓储不模拟行锁，所以测试按步骤串行驱动扫描或单个超时循环，
// 一次只让一个循环访问仓储；并发语义留给真实数据库验证。
type localHarness struct {
	ctx      context.Context
	cancel   context.CancelFunc
	app      *cmd.App
	repo     *repository.MemoryRepo
	mt       *localMockTime
	consumer *localConsumer
}

func defaultLocalConfig() config.Config {
	return config.Config{
		Server: config.ServerConfig{
			MaxRetry: 2,
			QueueNum: 1,
		},
		Timeout: config.TimeoutConfig{
			Unreached:    config.Duration(2 * time.Second),
			Pending:      config.Duration(5 * time.Second),
			Processing:   config.Duration(10 * time.Second),
			ScanInterval: config.Duration(5 * time.Millisecond),
		},
		Logging: config.LoggingConfig{
			Level:  "ERROR",
			Format: "text",
		},
	}
}

func newLocalHarness(t *testing.T, cfg config.Config) *localHarness {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	application, err := cmd.New(cfg, config.DEV)
	if err != nil {
		t.Fatalf("cmd.New() = %v", err)
	}

	mt := newLocalMockTime()
	application.Container.Time = mt
	application.Container.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	application.Container.PK = &localFakePrimaryKey{}
	application.ApplyResultService = application.Container.NewApplyResultService()
	application.TimeoutService = application.Container.NewTimeoutService()

	consumer := newLocalConsumer(application.ApplyResultService, 1, "^test-")
	subscriptions := gateway.NewLocalSubscriptions([]port.Consumer{consumer})

	if err := application.Start(ctx, subscriptions); err != nil {
		t.Fatalf("App.Start() = %v", err)
	}

	repo, ok := application.Container.Repo.(*repository.MemoryRepo)
	if !ok {
		t.Fatalf("测试环境应使用 *repository.MemoryRepo，实际 %T", application.Container.Repo)
	}

	return &localHarness{
		ctx:      ctx,
		cancel:   cancel,
		app:      application,
		repo:     repo,
		mt:       mt,
		consumer: consumer,
	}
}

func (h *localHarness) submit(
	ctx context.Context,
	id event_group_id.EventGroupID,
	seq int,
	end bool,
	payload string,
) (types.EventID, error) {
	return h.app.SubmitService.AddEvent(ctx, id, seq, end, []byte(payload))
}

func (h *localHarness) mustSubmit(
	t *testing.T,
	id event_group_id.EventGroupID,
	seq int,
	end bool,
	payload string,
) types.EventID {
	t.Helper()
	eventID, err := h.submit(h.ctx, id, seq, end, payload)
	if err != nil {
		t.Fatalf("提交 seq=%d 失败：%v", seq, err)
	}
	return eventID
}

func (h *localHarness) group(
	t *testing.T,
	id event_group_id.EventGroupID,
) event_group.EventGroup {
	t.Helper()
	got, err := h.repo.GetEventGroup(h.ctx, id)
	if err != nil {
		t.Fatalf("读取事件组失败：%v", err)
	}
	return got
}

// scanForDelivery 只跑一次领取循环：等到本地消费者收到事件组后取消循环并等待它退出，
// 之后测试再访问仓储（不并发访问内存表）。
func (h *localHarness) scanForDelivery(t *testing.T) event_group.EventGroup {
	t.Helper()

	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- h.app.DistributeService.ScanAndDistribute(ctx)
	}()

	delivered := h.consumer.next(t)
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("ScanAndDistribute() = %v", err)
	}
	return delivered
}

// runLoop 运行单个循环一小段时间，然后取消并等待它退出。
func (h *localHarness) runLoop(t *testing.T, loop func(context.Context) error) {
	t.Helper()

	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- loop(ctx)
	}()

	// ScanInterval 是 5ms，让 ticker 至少触发几次。
	time.Sleep(50 * time.Millisecond)
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("后台循环返回错误：%v", err)
	}
}

func assertGroupState(t *testing.T, got event_group.EventGroup, want state.State, retry int) {
	t.Helper()
	if got.State != want || got.Retry != retry {
		t.Fatalf("事件组状态 = %v retry %d，期望 %v retry %d", got.State, got.Retry, want, retry)
	}
}

func assertPayloads(t *testing.T, group event_group.EventGroup, want ...string) {
	t.Helper()

	if len(group.Events) != len(want) {
		t.Fatalf("事件条数 = %d，期望 %d；实际 %+v", len(group.Events), len(want), group.Events)
	}
	for i, payload := range want {
		if group.Events[i].Seq != i+1 {
			t.Fatalf("第 %d 条事件 seq = %d，期望 %d", i, group.Events[i].Seq, i+1)
		}
		if string(group.Events[i].Payload) != payload {
			t.Fatalf("seq=%d 的 payload = %q，期望 %q", i+1, group.Events[i].Payload, payload)
		}
	}
}

func TestLocalToLocalOutOfOrderEventGroup(t *testing.T) {
	h := newLocalHarness(t, defaultLocalConfig())
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "test-out-of-order"}

	// 先写 seq=3，再写结束事件 end=true 的 seq=2：
	// seq=3 超出截止序号，应被清理；此时缺少 seq=1，还不能投递。
	h.mustSubmit(t, id, 3, false, "three")
	h.mustSubmit(t, id, 2, true, "two")

	got := h.group(t, id)
	assertGroupState(t, got, state.Pending, 0)
	if _, err := h.repo.FindClaimableGroup(h.ctx, 1); !errors.Is(err, repository.ErrUnavailable) {
		t.Fatalf("缺少 seq=1 时不应有可领取组，实际错误 %v", err)
	}

	// 补齐 seq=1 后才能领取，消费者拿到的应是按 seq 排好的完整事件组。
	h.mustSubmit(t, id, 1, false, "one")

	delivered := h.scanForDelivery(t)
	if delivered.EventGroupID != id {
		t.Fatalf("收到的事件组 ID = %+v，期望 %+v", delivered.EventGroupID, id)
	}
	assertPayloads(t, delivered, "one", "two")
	assertGroupState(t, h.group(t, id), state.Processing, 0)

	if _, err := h.consumer.report(h.ctx, id, true); err != nil {
		t.Fatalf("回写成功结果失败：%v", err)
	}
	assertGroupState(t, h.group(t, id), state.Success, 0)

	// 终态后再推进时钟并逐个跑超时循环，状态不应改变。
	h.mt.Advance(time.Hour)
	h.runLoop(t, h.app.TimeoutService.HandleUnreachedTimeout)
	h.runLoop(t, h.app.TimeoutService.HandlePendingTimeout)
	h.runLoop(t, h.app.TimeoutService.HandleProcessingTimeout)
	assertGroupState(t, h.group(t, id), state.Success, 0)
	h.consumer.expectNoDelivery(t, 20*time.Millisecond)
}

func TestLocalToLocalRejectsDuplicateAndConflictingEvents(t *testing.T) {
	h := newLocalHarness(t, defaultLocalConfig())
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "test-conflict"}

	h.mustSubmit(t, id, 1, false, "one")

	if _, err := h.submit(h.ctx, id, 1, false, "one"); !errors.Is(err, repository.ErrAlreadyExists) {
		t.Fatalf("同 seq 同内容期望 ErrAlreadyExists，实际 %v", err)
	}
	if _, err := h.submit(h.ctx, id, 1, false, "different"); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("同 seq 不同内容期望 ErrConflict，实际 %v", err)
	}

	h.mustSubmit(t, id, 2, true, "two")

	if _, err := h.submit(h.ctx, id, 3, true, "three"); !errors.Is(err, event_group.ErrDuplicateEndEvent) {
		t.Fatalf("重复结束事件期望 ErrDuplicateEndEvent，实际 %v", err)
	}
	if _, err := h.submit(h.ctx, id, 3, false, "three"); !errors.Is(err, event_group.ErrEventSeqExceedsEnd) {
		t.Fatalf("超出截止序号期望 ErrEventSeqExceedsEnd，实际 %v", err)
	}

	delivered := h.scanForDelivery(t)
	assertPayloads(t, delivered, "one", "two")
	assertGroupState(t, h.group(t, id), state.Processing, 0)

	if _, err := h.consumer.report(h.ctx, id, true); err != nil {
		t.Fatalf("回写成功结果失败：%v", err)
	}
	assertGroupState(t, h.group(t, id), state.Success, 0)
}

func TestLocalToLocalPendingTimeout(t *testing.T) {
	h := newLocalHarness(t, defaultLocalConfig())
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "test-pending-timeout"}

	// 只有普通事件，没有结束事件，组一直处于 Pending。
	h.mustSubmit(t, id, 1, false, "only")
	assertGroupState(t, h.group(t, id), state.Pending, 0)

	// Pending 超时是 5s；只跑 Pending 超时循环。
	h.mt.Advance(6 * time.Second)
	h.runLoop(t, h.app.TimeoutService.HandlePendingTimeout)

	assertGroupState(t, h.group(t, id), state.Dead, 0)

	// 迟到结果不能把终态改回来。
	if _, err := h.consumer.report(h.ctx, id, true); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("终态回写结果期望 ErrNotFound，实际 %v", err)
	}
	assertGroupState(t, h.group(t, id), state.Dead, 0)
}

func TestLocalToLocalUnreachedTimeout(t *testing.T) {
	h := newLocalHarness(t, defaultLocalConfig())
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "test-unreached-timeout"}

	// seq=2 先到，seq=1 缺失；未到达序号超时是 2s，Pending 超时是 5s。
	h.mustSubmit(t, id, 2, false, "two")
	assertGroupState(t, h.group(t, id), state.Pending, 0)

	h.mt.Advance(3 * time.Second)
	h.runLoop(t, h.app.TimeoutService.HandleUnreachedTimeout)

	assertGroupState(t, h.group(t, id), state.Dead, 0)
}

func TestLocalToLocalProcessingTimeoutThenSuccess(t *testing.T) {
	cfg := defaultLocalConfig()
	cfg.Server.MaxRetry = 2
	cfg.Timeout.Processing = config.Duration(time.Second)

	h := newLocalHarness(t, cfg)
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "test-processing-timeout-success"}

	h.mustSubmit(t, id, 1, true, "one")
	h.scanForDelivery(t)
	assertGroupState(t, h.group(t, id), state.Processing, 0)

	// 第一次不回报结果，处理超时后组失败。
	h.mt.Advance(2 * time.Second)
	h.runLoop(t, h.app.TimeoutService.HandleProcessingTimeout)
	assertGroupState(t, h.group(t, id), state.Failed, 1)

	// Failed 组被重新领取，消费者再次收到同一事件组。
	second := h.scanForDelivery(t)
	assertPayloads(t, second, "one")
	assertGroupState(t, h.group(t, id), state.Processing, 1)

	if _, err := h.consumer.report(h.ctx, id, true); err != nil {
		t.Fatalf("回写成功结果失败：%v", err)
	}
	assertGroupState(t, h.group(t, id), state.Success, 1)
}

func TestLocalToLocalProcessingTimeoutReachesDead(t *testing.T) {
	cfg := defaultLocalConfig()
	cfg.Server.MaxRetry = 1
	cfg.Timeout.Processing = config.Duration(time.Second)

	h := newLocalHarness(t, cfg)
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "test-processing-timeout-dead"}

	h.mustSubmit(t, id, 1, true, "one")
	h.scanForDelivery(t)
	assertGroupState(t, h.group(t, id), state.Processing, 0)

	// 第一次处理超时，达到重试上限前会重新领取一次。
	h.mt.Advance(2 * time.Second)
	h.runLoop(t, h.app.TimeoutService.HandleProcessingTimeout)
	assertGroupState(t, h.group(t, id), state.Failed, 1)

	h.scanForDelivery(t)
	assertGroupState(t, h.group(t, id), state.Processing, 1)

	// 再次处理超时，达到 maxRetry=1，进入 Dead。
	h.mt.Advance(2 * time.Second)
	h.runLoop(t, h.app.TimeoutService.HandleProcessingTimeout)
	assertGroupState(t, h.group(t, id), state.Dead, 1)

	if _, err := h.consumer.report(h.ctx, id, true); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("终态回写结果期望 ErrNotFound，实际 %v", err)
	}
	assertGroupState(t, h.group(t, id), state.Dead, 1)
}

func TestLocalToLocalFailedResultRetryThenSuccess(t *testing.T) {
	cfg := defaultLocalConfig()
	cfg.Server.MaxRetry = 2

	h := newLocalHarness(t, cfg)
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "test-result-retry"}

	h.mustSubmit(t, id, 1, true, "one")
	h.scanForDelivery(t)
	assertGroupState(t, h.group(t, id), state.Processing, 0)

	if _, err := h.consumer.report(h.ctx, id, false); err != nil {
		t.Fatalf("回写失败结果失败：%v", err)
	}
	assertGroupState(t, h.group(t, id), state.Failed, 1)

	// Failed 组会被重新领取，消费者再次收到同一事件组。
	h.scanForDelivery(t)
	assertGroupState(t, h.group(t, id), state.Processing, 1)

	if _, err := h.consumer.report(h.ctx, id, true); err != nil {
		t.Fatalf("回写成功结果失败：%v", err)
	}
	assertGroupState(t, h.group(t, id), state.Success, 1)
	h.consumer.expectNoDelivery(t, 20*time.Millisecond)
}
