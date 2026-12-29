package sample

import (
	"context"
	"log/slog"
	"net"
	"time"

	"github.com/SumengQAQ/light-mq/cmd"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
)

// WaitListening 等 addr 能连上（HTTP 服务启动完成）。
func WaitListening(addr string) {
	for i := 0; i < 100; i++ {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	slog.Warn("wait listening timeout", "addr", addr)
}

// WaitSuccess 轮询直到事件组进入 Success。
func WaitSuccess(ctx context.Context, app *cmd.App, id event_group_id.EventGroupID) {
	deadline := time.Now().Add(5 * time.Second)
	for {
		g, err := app.Container.Repo.GetEventGroup(ctx, id)
		if err == nil && g.State == state.Success {
			slog.Info("event group processed", "group", id.GroupName)
			return
		}
		if time.Now().After(deadline) {
			slog.Warn("wait event group success timeout", "group", id.GroupName)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}
