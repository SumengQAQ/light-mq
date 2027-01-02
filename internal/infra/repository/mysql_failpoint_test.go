//go:build mysql && failpoint

package repository

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/pingcap/failpoint"
)

func TestMySQLFailpointAddEventAfterInsertRollsBack(t *testing.T) {
	repo, txManager, mt := newMySQLIntegrationRepo(t)
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "failpoint_after_insert"}

	const fp = "github.com/SumengQAQ/light-mq/internal/infra/repository/add_event_after_insert"
	if err := failpoint.Enable(fp, "return(true)"); err != nil {
		t.Fatalf("启用 failpoint 失败: %v", err)
	}
	defer func() {
		if err := failpoint.Disable(fp); err != nil {
			t.Errorf("关闭 failpoint 失败: %v", err)
		}
	}()

	err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.AddNewEvent(ctx, event.Event{
			EventID:      "fp-event-1",
			EventGroupID: id,
			Seq:          1,
			End:          false,
			Payload:      []byte("x"),
		}, mt)
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("期望 failpoint 返回 ErrConflict，实际 %v", err)
	}

	// event 已经插入成功，但随后 failpoint 返回错误，整个事务应回滚
	var eventCount, groupCount int
	if err := txManager.DB().GetContext(ctx, &eventCount, "SELECT COUNT(*) FROM event"); err != nil {
		t.Fatalf("查询 event 数量失败: %v", err)
	}
	if err := txManager.DB().GetContext(ctx, &groupCount, "SELECT COUNT(*) FROM group_state"); err != nil {
		t.Fatalf("查询 group_state 数量失败: %v", err)
	}
	if eventCount != 0 || groupCount != 0 {
		t.Fatalf("事务应回滚，实际 event=%d group_state=%d", eventCount, groupCount)
	}
}

func TestMySQLFailpointUpdateStateAfterUpdateRollsBack(t *testing.T) {
	repo, txManager, mt := newMySQLIntegrationRepo(t)
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "failpoint_update_state"}

	// 先正常创建并收齐一个 Pending 组
	if err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		if err := repo.AddNewEvent(ctx, event.Event{
			EventID:      "fp-update-1",
			EventGroupID: id,
			Seq:          1,
			End:          true,
			Payload:      []byte("x"),
		}, mt); err != nil {
			return err
		}
		return repo.EnableEventTimer(ctx, id, mt, 1, 30*time.Second)
	}); err != nil {
		t.Fatalf("准备事件组失败: %v", err)
	}

	group, err := repo.GetEventGroup(ctx, id)
	if err != nil {
		t.Fatalf("读取事件组失败: %v", err)
	}
	processing, err := group.MarkProcessing()
	if err != nil {
		t.Fatalf("MarkProcessing 失败: %v", err)
	}

	const fp = "github.com/SumengQAQ/light-mq/internal/infra/repository/update_event_group_state_after_update"
	if err := failpoint.Enable(fp, "return(true)"); err != nil {
		t.Fatalf("启用 failpoint 失败: %v", err)
	}
	defer func() {
		if err := failpoint.Disable(fp); err != nil {
			t.Errorf("关闭 failpoint 失败: %v", err)
		}
	}()

	err = withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.UpdateEventGroupState(ctx, processing, mt)
	})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("期望 failpoint 返回 ErrUnavailable，实际 %v", err)
	}

	// 更新失败后事务回滚，组应仍然是 Pending
	group, err = repo.GetEventGroup(ctx, id)
	if err != nil {
		t.Fatalf("读取事件组失败: %v", err)
	}
	if group.State != state.Pending {
		t.Fatalf("事务回滚后状态应为 Pending，实际 %v", group.State)
	}
}

const repoFailpointPrefix = "github.com/SumengQAQ/light-mq/internal/infra/repository/"

func enableRepoFailpoint(t *testing.T, name string) {
	t.Helper()
	fp := repoFailpointPrefix + name
	if err := failpoint.Enable(fp, "return(true)"); err != nil {
		t.Fatalf("启用 failpoint %s 失败: %v", name, err)
	}
	t.Cleanup(func() {
		if err := failpoint.Disable(fp); err != nil {
			t.Errorf("关闭 failpoint %s 失败: %v", name, err)
		}
	})
}

func addFailpointEvent(
	t *testing.T,
	txManager *MySQLTransactionManager,
	repo *MySQLRepo,
	mt *MockTime,
	id event_group_id.EventGroupID,
	eventID string,
	seq int,
	end bool,
) {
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
		t.Fatalf("准备事件 %s 失败: %v", eventID, err)
	}
}

func countTableRows(t *testing.T, txManager *MySQLTransactionManager, table string) int {
	t.Helper()
	var count int
	if err := txManager.DB().GetContext(context.Background(), &count, "SELECT COUNT(*) FROM "+table); err != nil {
		t.Fatalf("查询 %s 行数失败: %v", table, err)
	}
	return count
}

func eventSeqs(
	t *testing.T,
	txManager *MySQLTransactionManager,
	ctx context.Context,
	id event_group_id.EventGroupID,
) []int {
	t.Helper()
	var seqs []int
	if err := txManager.DB().SelectContext(ctx, &seqs,
		"SELECT seq FROM event WHERE queue_id = ? AND group_name = ? ORDER BY seq",
		id.QueueID, id.GroupName,
	); err != nil {
		t.Fatalf("查询事件序号失败: %v", err)
	}
	return seqs
}

func getFailpointGroupState(
	t *testing.T,
	txManager *MySQLTransactionManager,
	ctx context.Context,
	id event_group_id.EventGroupID,
) EventGroupStateDB {
	t.Helper()
	var stateDB EventGroupStateDB
	if err := txManager.DB().GetContext(ctx, &stateDB, `
		SELECT queue_id, group_name, amount, state, retry, `+"`end`"+`, end_seq, update_at
		FROM group_state
		WHERE queue_id = ? AND group_name = ?`,
		id.QueueID, id.GroupName,
	); err != nil {
		t.Fatalf("查询组状态失败: %v", err)
	}
	return stateDB
}

func TestMySQLFailpointAddEventAfterGroupStateInsertRollsBack(t *testing.T) {
	repo, txManager, mt := newMySQLIntegrationRepo(t)
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "fp_after_group_state"}

	enableRepoFailpoint(t, "add_event_after_insert_group_state")

	err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.AddNewEvent(ctx, event.Event{
			EventID:      "fp-a-1",
			EventGroupID: id,
			Seq:          1,
			End:          false,
			Payload:      []byte("x"),
		}, mt)
	})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("期望 failpoint 返回 ErrUnavailable，实际 %v", err)
	}

	// event 和 group_state 都已写入，随后 failpoint 返回错误，两张表都应回滚
	if eventCount, groupCount := countTableRows(t, txManager, "event"), countTableRows(t, txManager, "group_state"); eventCount != 0 || groupCount != 0 {
		t.Fatalf("事务应回滚，实际 event=%d group_state=%d", eventCount, groupCount)
	}
}

func TestMySQLFailpointAddEventAfterUpdateAmountRollsBack(t *testing.T) {
	repo, txManager, mt := newMySQLIntegrationRepo(t)
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "fp_after_amount"}

	addFailpointEvent(t, txManager, repo, mt, id, "fp-prep-1", 1, false)
	enableRepoFailpoint(t, "add_event_after_update_amount")

	err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.AddNewEvent(ctx, event.Event{
			EventID:      "fp-2",
			EventGroupID: id,
			Seq:          2,
			End:          false,
			Payload:      []byte("x"),
		}, mt)
	})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("期望 failpoint 返回 ErrUnavailable，实际 %v", err)
	}

	if seqs := eventSeqs(t, txManager, ctx, id); !slices.Equal(seqs, []int{1}) {
		t.Fatalf("事务回滚后只应保留 seq=1，实际 %v", seqs)
	}
	stateDB := getFailpointGroupState(t, txManager, ctx, id)
	if stateDB.Amount != 1 {
		t.Fatalf("事务回滚后 amount 应为 1，实际 %d", stateDB.Amount)
	}
}

func TestMySQLFailpointAddEventAfterDeleteExceededRollsBack(t *testing.T) {
	repo, txManager, mt := newMySQLIntegrationRepo(t)
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "fp_after_delete"}

	addFailpointEvent(t, txManager, repo, mt, id, "fp-prep-1", 1, false)
	addFailpointEvent(t, txManager, repo, mt, id, "fp-prep-5", 5, false)
	enableRepoFailpoint(t, "add_event_after_delete_exceeded")

	// 首个结束事件 seq=3：先 DELETE 超界的 seq=5，随后 failpoint 返回错误
	err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.AddNewEvent(ctx, event.Event{
			EventID:      "fp-end-3",
			EventGroupID: id,
			Seq:          3,
			End:          true,
			Payload:      []byte("x"),
		}, mt)
	})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("期望 failpoint 返回 ErrUnavailable，实际 %v", err)
	}

	// DELETE 应随事务回滚，seq=5 和结束事件都不应留下
	if seqs := eventSeqs(t, txManager, ctx, id); !slices.Equal(seqs, []int{1, 5}) {
		t.Fatalf("事务回滚后事件序号应为 [1 5]，实际 %v", seqs)
	}
	stateDB := getFailpointGroupState(t, txManager, ctx, id)
	if stateDB.Amount != 2 || stateDB.End || stateDB.EndSeq != 0 {
		t.Fatalf("事务回滚后组状态不应变化，实际 amount=%d end=%v end_seq=%d", stateDB.Amount, stateDB.End, stateDB.EndSeq)
	}
}

func TestMySQLFailpointAddEventAfterUpdateEndRollsBack(t *testing.T) {
	repo, txManager, mt := newMySQLIntegrationRepo(t)
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "fp_after_end"}

	addFailpointEvent(t, txManager, repo, mt, id, "fp-prep-1", 1, false)
	enableRepoFailpoint(t, "add_event_after_update_end")

	err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.AddNewEvent(ctx, event.Event{
			EventID:      "fp-end-3",
			EventGroupID: id,
			Seq:          3,
			End:          true,
			Payload:      []byte("x"),
		}, mt)
	})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("期望 failpoint 返回 ErrUnavailable，实际 %v", err)
	}

	if seqs := eventSeqs(t, txManager, ctx, id); !slices.Equal(seqs, []int{1}) {
		t.Fatalf("事务回滚后只应保留 seq=1，实际 %v", seqs)
	}
	stateDB := getFailpointGroupState(t, txManager, ctx, id)
	if stateDB.Amount != 1 || stateDB.End || stateDB.EndSeq != 0 {
		t.Fatalf("事务回滚后组状态不应变化，实际 amount=%d end=%v end_seq=%d", stateDB.Amount, stateDB.End, stateDB.EndSeq)
	}
}

func TestMySQLFailpointEnableEventTimerAfterGapsRollsBack(t *testing.T) {
	repo, txManager, mt := newMySQLIntegrationRepo(t)
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "fp_timer_gaps"}

	enableRepoFailpoint(t, "enable_event_timer_after_insert_gaps")

	// leSeq=3：先写 seq=1、2 的缺口计时，随后 failpoint 返回错误，seq=3 不会被写入
	err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.EnableEventTimer(ctx, id, mt, 3, 30*time.Second)
	})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("期望 failpoint 返回 ErrUnavailable，实际 %v", err)
	}

	if timerCount := countTableRows(t, txManager, "event_timeout"); timerCount != 0 {
		t.Fatalf("事务应回滚计时表，实际有 %d 条记录", timerCount)
	}
}

func TestMySQLFailpointEnableEventTimerAfterUpsertRollsBack(t *testing.T) {
	repo, txManager, mt := newMySQLIntegrationRepo(t)
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "fp_timer_upsert"}

	// 预置 seq=1 的旧计时，回滚后它应保持原值
	oldTimeout := mt.Now().Add(5 * time.Second)
	if _, err := txManager.DB().ExecContext(ctx,
		"INSERT INTO event_timeout (queue_id, group_name, seq, timeout) VALUES (?, ?, ?, ?)",
		id.QueueID, id.GroupName, 1, oldTimeout,
	); err != nil {
		t.Fatalf("预置计时记录失败: %v", err)
	}

	enableRepoFailpoint(t, "enable_event_timer_after_upsert")

	// leSeq=2：INSERT IGNORE 跳过 seq=1，再 upsert seq=2，随后 failpoint 返回错误
	err := withinMySQLTx(t, txManager, repo, func(ctx context.Context, repo port.Repository) error {
		return repo.EnableEventTimer(ctx, id, mt, 2, 30*time.Second)
	})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("期望 failpoint 返回 ErrUnavailable，实际 %v", err)
	}

	var rows []struct {
		Seq     int       `db:"seq"`
		Timeout time.Time `db:"timeout"`
	}
	if err := txManager.DB().SelectContext(ctx, &rows, `
		SELECT seq, timeout FROM event_timeout
		WHERE queue_id = ? AND group_name = ?
		ORDER BY seq`, id.QueueID, id.GroupName); err != nil {
		t.Fatalf("查询计时表失败: %v", err)
	}
	if len(rows) != 1 || rows[0].Seq != 1 || !rows[0].Timeout.Equal(oldTimeout) {
		t.Fatalf("事务回滚后应只保留 seq=1 的旧计时 %v，实际 %+v", oldTimeout, rows)
	}
}
