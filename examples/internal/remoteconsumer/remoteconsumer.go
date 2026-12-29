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
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/SumengQAQ/light-mq/internal/dto"
)

// Consumer 模拟一个远程消费者：它自己起一个 HTTP 服务，
// 中间件通过 RemoteSubscriptions 来拉订阅、POST 事件组；
// 处理完之后用 Reporter（RemoteResultReporter）把结果回写到中间件的 /results。
type Consumer struct {
	Addr     string
	Reporter port.ResultReporter
}

// Start 启动 HTTP 服务并立即返回（已经 listen 完），ctx 取消时会自动 Shutdown。
func (c *Consumer) Start(ctx context.Context) error {
	handlerURL := "http://" + c.Addr + "/handle"

	mux := http.NewServeMux()

	// 中间件 RemoteSubscriptions.GetSubscriptions 请求这个地址拿订阅
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(dto.SubscriptionDTO{
			QueueIDs:   []string{"1"},
			Pattern:    "example_.+",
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

			if _, err := c.Reporter.Report(context.Background(), result.Result{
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
