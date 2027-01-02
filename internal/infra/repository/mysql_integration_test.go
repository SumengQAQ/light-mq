//go:build mysql

package repository

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
)

func newMySQLIntegrationRepo(t *testing.T) (*MySQLRepo, *MySQLTransactionManager, *MockTime) {
	t.Helper()

	cfgPath := os.Getenv("LIGHTMQ_TEST_CONFIG")
	if cfgPath == "" {
		cfgPath = "../../config/config.toml"
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Skipf("读取配置失败，跳过 MySQL 集成测试: %v", err)
	}
	if dsn := os.Getenv("LIGHTMQ_TEST_DSN"); dsn != "" {
		cfg.Database.DSN = dsn
	}
	if cfg.Database.Driver == "" || cfg.Database.DSN == "" {
		t.Skip("未配置 database.driver / database.dsn，跳过 MySQL 集成测试")
	}

	txManager, err := NewMySQLTransactionManager(cfg.Database)
	if err != nil {
		t.Fatalf("连接 MySQL 失败: %v", err)
	}

	truncate := func() {
		for _, table := range []string{"event", "group_state", "event_timeout"} {
			if _, err := txManager.DB().Exec("TRUNCATE TABLE " + table); err != nil {
				t.Fatalf("清空表 %s 失败: %v", table, err)
			}
		}
	}

	truncate()
	t.Cleanup(func() { _ = txManager.Close() })
	t.Cleanup(truncate)

	mt := &MockTime{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	return NewMySQLRepo(txManager.DB()), txManager, mt
}

func withinMySQLTx(
	t *testing.T,
	txManager *MySQLTransactionManager,
	repo *MySQLRepo,
	fn func(ctx context.Context, repo port.Repository) error,
) error {
	t.Helper()
	return txManager.WithinTransaction(context.Background(), repo, fn)
}

func TestMySQLIntegrationAddNewEvent(t *testing.T) {
	repo, txManager, mt := newMySQLIntegrationRepo(t)
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "integration_add"}

	add := func(eventID string, seq int, end bool, payload string) error {
		return withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
			return repo.AddNewEvent(ctx, event.Event{
				EventID:      types.EventID(eventID),
				EventGroupID: id,
				Seq:          seq,
				End:          end,
				Payload:      []byte(payload),
			}, mt)
		})
	}

	if err := add("e1", 1, false, "one"); err != nil {
		t.Fatalf("写入 seq=1 失败: %v", err)
	}
	if err := add("e5", 5, false, "five"); err != nil {
		t.Fatalf("写入 seq=5 失败: %v", err)
	}

	group, err := repo.GetEventGroup(ctx, id)
	if err != nil {
		t.Fatalf("读取事件组失败: %v", err)
	}
	if len(group.Events) != 2 || group.Events[0].Seq != 1 || group.Events[1].Seq != 5 {
		t.Fatalf("写入 seq=1、5 后的事件顺序不对: %+v", group.Events)
	}

	// 首个截止事件确定边界，并删除 seq > 3 的旧事件
	if err := add("e3", 3, true, "three"); err != nil {
		t.Fatalf("写入截止事件 seq=3 失败: %v", err)
	}
	group, err = repo.GetEventGroup(ctx, id)
	if err != nil {
		t.Fatalf("读取事件组失败: %v", err)
	}
	if len(group.Events) != 2 || group.Events[0].Seq != 1 || group.Events[1].Seq != 3 || !group.Events[1].End {
		t.Fatalf("截止事件清理超界事件后结果不对: %+v", group.Events)
	}
	if group.State != state.Pending {
		t.Fatalf("新组状态应为 Pending，实际 %v", group.State)
	}

	// 同一 seq 重复写入（即便内容相同）合并为 ErrConflict
	if err := add("e1-dup", 1, false, "one"); !errors.Is(err, ErrConflict) {
		t.Fatalf("同 seq 重复期望 ErrConflict，实际 %v", err)
	}
	// event_id 重复
	if err := add("e1", 6, false, "six"); !errors.Is(err, ErrConflict) {
		t.Fatalf("event_id 重复期望 ErrConflict，实际 %v", err)
	}
	// 已截止后再来结束时事件
	if err := add("e4-end", 2, true, "end"); !errors.Is(err, event_group.ErrDuplicateEndEvent) {
		t.Fatalf("重复截止事件期望 ErrDuplicateEndEvent，实际 %v", err)
	}
	// 已截止后出现超过结束序号的事件
	if err := add("e4", 4, false, "four"); !errors.Is(err, event_group.ErrEventSeqExceedsEnd) {
		t.Fatalf("超过结束序号期望 ErrEventSeqExceedsEnd，实际 %v", err)
	}

	// 出错事务回滚，不应该多出事件
	group, err = repo.GetEventGroup(ctx, id)
	if err != nil {
		t.Fatalf("读取事件组失败: %v", err)
	}
	if len(group.Events) != 2 {
		t.Fatalf("失败写入后事件数量不对: %+v", group.Events)
	}

	// 截止事件之后补上缺失的 seq=2，组这才收齐
	if err := add("e2", 2, false, "two"); err != nil {
		t.Fatalf("补写 seq=2 失败: %v", err)
	}

	ids, err := repo.FindClaimableGroupID(ctx, 1)
	if err != nil {
		t.Fatalf("查询可领取组失败: %v", err)
	}
	if len(ids) != 1 || ids[0].GroupName != id.GroupName {
		t.Fatalf("期望查到 1 个可领取组，实际 %+v", ids)
	}

	// 领取 -> Processing
	processing, err := group.MarkProcessing()
	if err != nil {
		t.Fatalf("MarkProcessing 失败: %v", err)
	}
	if err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.UpdateEventGroupState(ctx, processing, mt)
	}); err != nil {
		t.Fatalf("更新为 Processing 失败: %v", err)
	}
	group, err = repo.GetEventGroup(ctx, id)
	if err != nil {
		t.Fatalf("读取事件组失败: %v", err)
	}
	if group.State != state.Processing {
		t.Fatalf("期望 Processing，实际 %v", group.State)
	}
	if ids, err := repo.FindClaimableGroupID(ctx, 1); !errors.Is(err, ErrEmpty) || len(ids) != 0 {
		t.Fatalf("Processing 组不应可领取: ids=%+v err=%v", ids, err)
	}
	if _, err := repo.GetEventGroupWithoutTerminal(ctx, id); err != nil {
		t.Fatalf("Processing 组应该能读到，实际 %v", err)
	}

	// 结果成功 -> Success，终态组不再被 GetEventGroupWithoutTerminal 读到
	success, err := group.ApplyResult(true, 3)
	if err != nil {
		t.Fatalf("ApplyResult 失败: %v", err)
	}
	if err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.UpdateEventGroupState(ctx, success, mt)
	}); err != nil {
		t.Fatalf("更新为 Success 失败: %v", err)
	}
	group, err = repo.GetEventGroup(ctx, id)
	if err != nil {
		t.Fatalf("读取事件组失败: %v", err)
	}
	if group.State != state.Success {
		t.Fatalf("期望 Success，实际 %v", group.State)
	}
	if _, err := repo.GetEventGroupWithoutTerminal(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("终态组期望 ErrNotFound，实际 %v", err)
	}
}

func TestMySQLIntegrationTimeouts(t *testing.T) {
	repo, txManager, mt := newMySQLIntegrationRepo(t)
	ctx := context.Background()

	pendingID := event_group_id.EventGroupID{QueueID: 1, GroupName: "timeout_pending"}
	collectedID := event_group_id.EventGroupID{QueueID: 1, GroupName: "timeout_collected"}
	processingID := event_group_id.EventGroupID{QueueID: 1, GroupName: "timeout_processing"}

	add := func(id event_group_id.EventGroupID, eventID string, seq int, end bool) {
		t.Helper()
		err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
			return repo.AddNewEvent(ctx, event.Event{
				EventID:      types.EventID(eventID),
				EventGroupID: id,
				Seq:          seq,
				End:          end,
				Payload:      []byte("x"),
			}, mt)
		})
		if err != nil {
			t.Fatalf("写入 %s 失败: %v", id.GroupName, err)
		}
	}

	add(pendingID, "p1", 1, false)
	add(collectedID, "c1", 1, true)
	add(processingID, "r1", 1, true)

	// 把 processingID 的组置为 Processing
	processing, err := repo.GetEventGroup(ctx, processingID)
	if err != nil {
		t.Fatalf("读取 processing 组失败: %v", err)
	}
	processing, err = processing.MarkProcessing()
	if err != nil {
		t.Fatalf("MarkProcessing 失败: %v", err)
	}
	if err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.UpdateEventGroupState(ctx, processing, mt)
	}); err != nil {
		t.Fatalf("更新 processing 组失败: %v", err)
	}

	// pendingID 建立缺口计时：seq=1、2 在 now+30s 到期，seq=3 为 Permanent
	if err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.EnableEventTimer(ctx, pendingID, mt, 3, 30*time.Second)
	}); err != nil {
		t.Fatalf("EnableEventTimer 失败: %v", err)
	}

	mt.Sleep(10 * time.Second)
	// 再次到达 seq=2：seq=2 变为 Permanent，seq=1 的旧截止时间不应顺延
	if err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.EnableEventTimer(ctx, pendingID, mt, 2, 30*time.Second)
	}); err != nil {
		t.Fatalf("第二次 EnableEventTimer 失败: %v", err)
	}

	type timeoutRow struct {
		Seq     int       `db:"seq"`
		Timeout time.Time `db:"timeout"`
	}
	var rows []timeoutRow
	if err := txManager.DB().SelectContext(ctx, &rows, `
		SELECT seq, timeout FROM event_timeout
		WHERE queue_id = ? AND group_name = ?
		ORDER BY seq`, pendingID.QueueID, pendingID.GroupName); err != nil {
		t.Fatalf("查询超时表失败: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("期望 3 条计时记录，实际 %+v", rows)
	}
	if rows[0].Timeout.Unix() != mt.now.Add(-10*time.Second).Add(30*time.Second).Unix() {
		t.Fatalf("seq=1 的截止时间被重置了: %v", rows[0].Timeout)
	}
	if rows[1].Timeout.Unix() != config.Permanent.Unix() {
		t.Fatalf("seq=2 应变为 Permanent，实际 %v", rows[1].Timeout)
	}
	if rows[2].Timeout.Unix() != config.Permanent.Unix() {
		t.Fatalf("seq=3 应为 Permanent，实际 %v", rows[2].Timeout)
	}

	// 推进到 31s：缺口 seq=1 已过期，但 Pending / Processing 窗口（按 1 分钟测）还没到
	mt.Sleep(21 * time.Second)

	unreached, err := repo.GetEventGroupsWhichUnreachedTimeout(ctx, mt)
	if err != nil {
		t.Fatalf("查询缺口超时失败: %v", err)
	}
	if len(unreached) != 1 || unreached[0].GroupName != pendingID.GroupName {
		t.Fatalf("缺口超时候选不对: %+v", unreached)
	}

	// 清理 seq > 1（只剩 seq=1 仍过期），再清理 seq > 0 全部删掉
	if err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.CleanUpTimeoutTable(ctx, pendingID, 0)
	}); err != nil {
		t.Fatalf("CleanUpTimeoutTable 失败: %v", err)
	}
	if _, err := repo.GetEventGroupsWhichUnreachedTimeout(ctx, mt); !errors.Is(err, ErrEmpty) {
		t.Fatalf("清理后无候选应返回 ErrEmpty，实际 %v", err)
	}

	// 推进到超过 1 分钟：Pending 超时只返回未收齐的 pendingID
	mt.Sleep(40 * time.Second)

	pendingGroups, err := repo.GetEventGroupsWhichPendingTimeout(ctx, mt, time.Minute)
	if err != nil {
		t.Fatalf("查询 Pending 超时失败: %v", err)
	}
	if len(pendingGroups) != 1 || pendingGroups[0].GroupName != pendingID.GroupName {
		t.Fatalf("Pending 超时候选不对: %+v", pendingGroups)
	}

	processingGroups, err := repo.GetEventGroupsWhichProcessingTimeout(ctx, mt, time.Minute)
	if err != nil {
		t.Fatalf("查询 Processing 超时失败: %v", err)
	}
	if len(processingGroups) != 1 || processingGroups[0].GroupName != processingID.GroupName {
		t.Fatalf("Processing 超时候选不对: %+v", processingGroups)
	}
}
