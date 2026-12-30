package remoteconsumer

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/dto"
)

// Consumer 模拟一个远程消费者：它自己起一个 HTTP 服务，
// 中间件通过 RemoteSubscriptions 来拉订阅、POST 事件组；
// 处理完之后通过 ResultHandler（远程示例是 gateway.RemoteClient）把结果回写到中间件的 /results。
type ResultHandler interface {
	HandleResult(ctx context.Context, res result.Result) (state.State, error)
}

type Consumer struct {
	Addr          string
	ResultHandler ResultHandler
	// QueueIDs / Pattern 留空时使用默认值（队列 1，example_.+）。
	QueueIDs []string
	Pattern  string
}

// Start 启动 HTTP 服务并立即返回（已经 listen 完），ctx 取消时会自动 Shutdown。
func (c *Consumer) Start(ctx context.Context) error {
	handlerURL := "http://" + c.Addr + "/handle"

	mux := http.NewServeMux()

	// 中间件 RemoteSubscriptions.GetSubscriptions 请求这个地址拿订阅
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		queueIDs := c.QueueIDs
		if len(queueIDs) == 0 {
			queueIDs = []string{"1"}
		}
		pattern := c.Pattern
		if pattern == "" {
			pattern = "example_.+"
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(dto.SubscriptionDTO{
			QueueIDs:   queueIDs,
			Pattern:    pattern,
			HandlerURL: handlerURL,
		})
	})

	// 中间件 RemoteSubscriptions.Send 会把事件组 POST 到这里
	mux.HandleFunc("POST /handle", func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()

		var group event_group.EventGroup
		if err := json.NewDecoder(r.Body).Decode(&group); err != nil {
			slog.Error("decode event group failed", "error", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		go func() {
			// 模拟业务处理
			time.Sleep(50 * time.Millisecond)

			if _, err := c.ResultHandler.HandleResult(context.Background(), result.Result{
				EventGroupID: group.EventGroupID,
				Success:      true,
			}); err != nil {
				slog.Error("report result failed", "error", err)
				return
			}

			slog.Info("event group processed", "group", group.EventGroupID.GroupName)
		}()

		w.WriteHeader(http.StatusOK)
	})

	ln, err := net.Listen("tcp", c.Addr)
	if err != nil {
		return err
	}

	server := &http.Server{Handler: mux}
	go func() {
		_ = server.Serve(ln)
	}()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	return nil
}
