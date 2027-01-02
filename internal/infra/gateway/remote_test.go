package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/dto"
)

func canceledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func writeSubscriptionDTO(w http.ResponseWriter, queueIDs []string, pattern, handlerURL string) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(dto.SubscriptionDTO{
		QueueIDs:   queueIDs,
		Pattern:    pattern,
		HandlerURL: handlerURL,
	})
}

func TestRemoteClientSuccess(t *testing.T) {
	var gotEvent dto.AddEventIn
	var gotResult dto.HandleResultIn

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/events":
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			_ = json.NewDecoder(r.Body).Decode(&gotEvent)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"evt-1"}`))
		case "/results":
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			_ = json.NewDecoder(r.Body).Decode(&gotResult)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(dto.HandleResultOut{State: state.Processing})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewRemoteClient(srv.Client(), srv.URL, time.Second, 1<<20)
	ctx := context.Background()
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group"}

	eventID, err := client.AddEvent(ctx, id, 1, true, []byte("hello"))
	if err != nil {
		t.Fatalf("AddEvent 期望成功，实际 %v", err)
	}
	if eventID != "evt-1" {
		t.Fatalf("AddEvent 返回 ID = %q，期望 evt-1", eventID)
	}
	if gotEvent.QueueID != 1 || gotEvent.GroupName != "group" || gotEvent.Seq != 1 || !gotEvent.End || string(gotEvent.Payload) != "hello" {
		t.Fatalf("服务端收到的事件请求体不对: %+v", gotEvent)
	}

	newState, err := client.HandleResult(ctx, result.Result{EventGroupID: id, Success: true})
	if err != nil {
		t.Fatalf("HandleResult 期望成功，实际 %v", err)
	}
	if newState != state.Processing {
		t.Fatalf("HandleResult 返回状态 = %v，期望 Processing", newState)
	}
	if gotResult.QueueID != 1 || gotResult.GroupName != "group" || !gotResult.Success {
		t.Fatalf("服务端收到的结果请求体不对: %+v", gotResult)
	}
}

func TestRemoteClientFailures(t *testing.T) {
	id := event_group_id.EventGroupID{QueueID: 1, GroupName: "group"}

	tests := []struct {
		name        string
		handler     http.HandlerFunc
		baseURL     func(serverURL string) string
		timeout     time.Duration
		maxBytes    int64
		ctx         context.Context
		closeServer bool
		wantErr     error
		wantRetry   config.RetryAbility
	}{
		{
			name: "非 2xx 状态码",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)
			},
			wantErr:   ErrBadStatus,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "响应不是合法 JSON",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte("{bad"))
			},
			wantErr:   ErrDecode,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "空响应体",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusCreated)
			},
			wantErr:   ErrDecode,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "响应超过大小上限",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"` + strings.Repeat("a", 64) + `"}`))
			},
			maxBytes:  8,
			wantErr:   ErrDecode,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "服务端处理超时",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				time.Sleep(100 * time.Millisecond)
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"evt-1"}`))
			},
			timeout:   20 * time.Millisecond,
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name:      "URL 非法",
			baseURL:   func(string) string { return "http://example.com/%zz" },
			wantErr:   ErrRequestBuild,
			wantRetry: config.RetryForbidden,
		},
		{
			name:      "调用方已取消",
			ctx:       canceledContext(),
			wantErr:   context.Canceled,
			wantRetry: config.RetryForbidden,
		},
		{
			name:        "连接被拒绝",
			closeServer: true,
			wantErr:     ErrRequest,
			wantRetry:   config.RetryAllowed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.handler == nil {
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write([]byte(`{"id":"evt-1"}`))
					return
				}
				tt.handler(w, r)
			}))
			if tt.closeServer {
				srv.Close()
			} else {
				defer srv.Close()
			}

			baseURL := srv.URL
			if tt.baseURL != nil {
				baseURL = tt.baseURL(srv.URL)
			}
			timeout := tt.timeout
			if timeout == 0 {
				timeout = time.Second
			}
			maxBytes := tt.maxBytes
			if maxBytes == 0 {
				maxBytes = 1 << 20
			}
			ctx := tt.ctx
			if ctx == nil {
				ctx = context.Background()
			}

			client := NewRemoteClient(srv.Client(), baseURL, timeout, maxBytes)
			_, err := client.AddEvent(ctx, id, 1, false, []byte("x"))
			assertGatewayOpFault(t, err, "RemoteClient.AddEvent", tt.wantErr, tt.wantRetry)
		})
	}
}

func TestRemoteClientHandleResultFailureOp(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
	}))
	defer srv.Close()

	client := NewRemoteClient(srv.Client(), srv.URL, time.Second, 1<<20)
	_, err := client.HandleResult(context.Background(), result.Result{
		EventGroupID: event_group_id.EventGroupID{QueueID: 1, GroupName: "group"},
		Success:      true,
	})
	assertGatewayOpFault(t, err, "RemoteClient.HandleResult", ErrBadStatus, config.RetryForbidden)
}

func TestRemoteClientPostEncodeFailure(t *testing.T) {
	client := NewRemoteClient(http.DefaultClient, "http://example.com", time.Second, 1<<20)
	err := client.post(
		context.Background(),
		"RemoteClient.AddEvent",
		"/events",
		map[string]any{"bad": make(chan int)},
		&dto.AddEventOut{},
	)
	assertGatewayOpFault(t, err, "RemoteClient.AddEvent", ErrEncode, config.RetryForbidden)
}

func TestRemoteSubscriptionsSendSuccess(t *testing.T) {
	var gotMethod string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	subs := NewRemoteSubscriptions(srv.Client(), []string{"http://unused"}, time.Second, 1<<20)
	if err := subs.Send(srv.URL)(context.Background(), []byte("payload")); err != nil {
		t.Fatalf("Send 期望成功，实际 %v", err)
	}
	if gotMethod != http.MethodPost {
		t.Fatalf("期望 POST，实际 %s", gotMethod)
	}
	if string(gotBody) != "payload" {
		t.Fatalf("服务端收到的 body = %q，期望 payload", gotBody)
	}
}

func TestRemoteSubscriptionsSendFailures(t *testing.T) {
	tests := []struct {
		name        string
		handler     http.HandlerFunc
		handlerURL  func(serverURL string) string
		timeout     time.Duration
		ctx         context.Context
		closeServer bool
		wantErr     error
		wantRetry   config.RetryAbility
	}{
		{
			name: "非 2xx 状态码",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)
			},
			wantErr:   ErrBadStatus,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "服务端处理超时",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				time.Sleep(100 * time.Millisecond)
				w.WriteHeader(http.StatusOK)
			},
			timeout:   20 * time.Millisecond,
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name:      "调用方已取消",
			ctx:       canceledContext(),
			wantErr:   context.Canceled,
			wantRetry: config.RetryForbidden,
		},
		{
			name:        "连接被拒绝",
			closeServer: true,
			wantErr:     ErrRequest,
			wantRetry:   config.RetryAllowed,
		},
		{
			name:       "handler URL 非法",
			handlerURL: func(string) string { return "http://example.com/%zz" },
			wantErr:    ErrRequestBuild,
			wantRetry:  config.RetryForbidden,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.handler == nil {
					w.WriteHeader(http.StatusOK)
					return
				}
				tt.handler(w, r)
			}))
			if tt.closeServer {
				srv.Close()
			} else {
				defer srv.Close()
			}

			handlerURL := srv.URL
			if tt.handlerURL != nil {
				handlerURL = tt.handlerURL(srv.URL)
			}
			timeout := tt.timeout
			if timeout == 0 {
				timeout = time.Second
			}
			ctx := tt.ctx
			if ctx == nil {
				ctx = context.Background()
			}

			subs := NewRemoteSubscriptions(srv.Client(), []string{"http://unused"}, timeout, 1<<20)
			err := subs.Send(handlerURL)(ctx, []byte("payload"))
			assertGatewayOpFault(t, err, "RemoteGateway.Send", tt.wantErr, tt.wantRetry)
		})
	}
}

func TestRemoteSubscriptionsGetSubscriptionsSuccess(t *testing.T) {
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeSubscriptionDTO(w, []string{"1", "2"}, "^group", "http://consumer1.invalid/send")
	}))
	defer srv1.Close()
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeSubscriptionDTO(w, []string{"3"}, ".*", "http://consumer2.invalid/send")
	}))
	defer srv2.Close()

	subs := NewRemoteSubscriptions(srv1.Client(), []string{srv1.URL, srv2.URL}, time.Second, 1<<20)
	got, err := subs.GetSubscriptions(context.Background())
	if err != nil {
		t.Fatalf("GetSubscriptions 期望成功，实际 %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("期望 2 个订阅，实际 %d 个: %+v", len(got), got)
	}

	// 多个 host 并发请求，返回顺序不固定，按正则内容查找
	byPattern := make(map[string]int, len(got))
	for i, sub := range got {
		byPattern[sub.Regexp.String()] = i
	}

	firstIdx, ok := byPattern["^group"]
	if !ok {
		t.Fatalf("缺少 pattern=^group 的订阅: %+v", got)
	}
	first := got[firstIdx]
	if !slices.Equal(first.QueueIDs, []types.QueueID{1, 2}) {
		t.Fatalf("queue IDs = %v，期望 [1 2]", first.QueueIDs)
	}
	if !first.Regexp.MatchString("group1") || first.Send == nil {
		t.Fatalf("订阅内容不对: %+v", first)
	}

	secondIdx, ok := byPattern[".*"]
	if !ok {
		t.Fatalf("缺少 pattern=.* 的订阅: %+v", got)
	}
	second := got[secondIdx]
	if !slices.Equal(second.QueueIDs, []types.QueueID{3}) {
		t.Fatalf("queue IDs = %v，期望 [3]", second.QueueIDs)
	}
}

func TestRemoteSubscriptionsGetSubscriptionsFailures(t *testing.T) {
	tests := []struct {
		name        string
		handler     http.HandlerFunc
		hostURL     func(serverURL string) string
		timeout     time.Duration
		ctx         context.Context
		closeServer bool
		wantErr     error
		wantRetry   config.RetryAbility
	}{
		{
			name: "非 200 状态码",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)
			},
			wantErr:   ErrBadStatus,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "响应不是合法 JSON",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte("{bad"))
			},
			wantErr:   ErrDecode,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "queue_ids 含非数字",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeSubscriptionDTO(w, []string{"abc"}, ".*", "http://consumer.invalid/send")
			},
			wantErr:   ErrDecode,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "正则非法",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeSubscriptionDTO(w, []string{"1"}, "[", "http://consumer.invalid/send")
			},
			wantErr:   ErrDecode,
			wantRetry: config.RetryForbidden,
		},
		{
			name: "服务端处理超时",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				time.Sleep(100 * time.Millisecond)
				writeSubscriptionDTO(w, []string{"1"}, ".*", "http://consumer.invalid/send")
			},
			timeout:   20 * time.Millisecond,
			wantErr:   ErrTimeout,
			wantRetry: config.RetryAllowed,
		},
		{
			name: "调用方已取消",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeSubscriptionDTO(w, []string{"1"}, ".*", "http://consumer.invalid/send")
			},
			ctx:       canceledContext(),
			wantErr:   context.Canceled,
			wantRetry: config.RetryForbidden,
		},
		{
			name:        "连接被拒绝",
			closeServer: true,
			wantErr:     ErrRequest,
			wantRetry:   config.RetryAllowed,
		},
		{
			name:      "host URL 非法",
			hostURL:   func(string) string { return "http://example.com/%zz" },
			wantErr:   ErrRequestBuild,
			wantRetry: config.RetryForbidden,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.handler == nil {
					writeSubscriptionDTO(w, []string{"1"}, ".*", "http://consumer.invalid/send")
					return
				}
				tt.handler(w, r)
			}))
			if tt.closeServer {
				srv.Close()
			} else {
				defer srv.Close()
			}

			host := srv.URL
			if tt.hostURL != nil {
				host = tt.hostURL(srv.URL)
			}
			timeout := tt.timeout
			if timeout == 0 {
				timeout = time.Second
			}
			ctx := tt.ctx
			if ctx == nil {
				ctx = context.Background()
			}

			subs := NewRemoteSubscriptions(srv.Client(), []string{host}, timeout, 1<<20)
			got, err := subs.GetSubscriptions(ctx)
			if got != nil {
				t.Errorf("失败时不应返回订阅，实际 %+v", got)
			}
			assertGatewayOpFault(t, err, "RemoteSubscriptions.GetSubscriptions", tt.wantErr, tt.wantRetry)
		})
	}
}

func TestRemoteSubscriptionsGetSubscriptionsPartialFailure(t *testing.T) {
	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeSubscriptionDTO(w, []string{"1"}, ".*", "http://consumer.invalid/send")
	}))
	defer okSrv.Close()
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer badSrv.Close()

	subs := NewRemoteSubscriptions(okSrv.Client(), []string{okSrv.URL, badSrv.URL}, time.Second, 1<<20)
	got, err := subs.GetSubscriptions(context.Background())
	if got != nil {
		t.Errorf("有 host 失败时不应返回部分订阅，实际 %+v", got)
	}
	assertGatewayOpFault(t, err, "RemoteSubscriptions.GetSubscriptions", ErrBadStatus, config.RetryForbidden)
}
