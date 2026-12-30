package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/dto"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

type RemoteSubscriptions struct {
	client *http.Client
	hosts  []string
}

func NewRemoteSubscriptions(client *http.Client, hosts []string) RemoteSubscriptions {
	return RemoteSubscriptions{client: client, hosts: hosts}
}

type requestResult struct {
	DTO dto.SubscriptionDTO
	Err error
}

func (r RemoteSubscriptions) GetSubscriptions(
	ctx context.Context,
) ([]subscription.HandlerSubscription, error) {
	const Op = "RemoteSubscriptions.GetSubscriptions"

	resultChan := make(chan requestResult, len(r.hosts))

	var wg sync.WaitGroup

	for _, host := range r.hosts {
		wg.Add(1)

		go func(host string) {
			defer wg.Done()

			req, err := http.NewRequestWithContext(
				ctx,
				http.MethodGet,
				host,
				nil,
			)
			if err != nil {
				resultChan <- requestResult{
					Err: fmt.Errorf("host %s: %w",
						host,
						ErrRequestBuild,
					)}
				return
			}

			resp, err := r.client.Do(req)
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					resultChan <- requestResult{
						Err: fmt.Errorf("host %s: %w",
							host,
							ErrTimeout,
						)}
					return
				}
				resultChan <- requestResult{
					Err: fmt.Errorf("host %s: %w",
						host,
						ErrRequest,
					)}
				return
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				resultChan <- requestResult{
					Err: fmt.Errorf("bad status code %d: %w",
						resp.StatusCode,
						ErrBadStatus,
					),
				}
				return
			}

			var res dto.SubscriptionDTO

			if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
				resultChan <- requestResult{
					Err: fmt.Errorf("try to decode but fail: %w", ErrDecode),
				}
			} else {
				resultChan <- requestResult{DTO: res}
			}
		}(host)
	}

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	var subscriptions []dto.SubscriptionDTO
	var errs []error

	for res := range resultChan {
		if res.Err != nil {
			errs = append(errs, res.Err)
		} else {
			subscriptions = append(subscriptions, res.DTO)
		}
	}

	if len(errs) > 0 {
		return nil, fault.OpError{
			Op:    Op,
			Err:   errors.Join(errs...),
			Retry: config.RetryForbidden,
		}
	}

	res := make([]subscription.HandlerSubscription, 0, len(subscriptions))

	for _, elem := range subscriptions {
		queueIDs := make([]types.QueueID, 0, len(elem.QueueIDs))

		for _, id := range elem.QueueIDs {
			queueID, err := strconv.Atoi(id)
			if err != nil {
				errs = append(errs, fmt.Errorf(
					"invalid queue ID %q: %w",
					id,
					ErrDecode,
				))
				continue
			}

			queueIDs = append(queueIDs, types.QueueID(queueID))
		}

		re, err := regexp.Compile(elem.Pattern)
		if err != nil {
			errs = append(errs, fmt.Errorf(
				"invalid regexp %s: %w",
				elem.Pattern,
				ErrDecode,
			))
			continue
		}

		res = append(res, subscription.HandlerSubscription{
			Rule: subscription.Rule{
				QueueIDs: queueIDs,
				Regexp:   re,
			},
			Send: r.Send(elem.HandlerURL),
		})
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fault.OpError{
			Op:    Op,
			Err:   errors.Join(errs...),
			Retry: config.RetryForbidden,
		}
	}

	return res, nil
}

func (r RemoteSubscriptions) Send(handlerURL string) func(context.Context, []byte) error {
	return func(ctx context.Context, data []byte) error {
		const Op = "RemoteGateway.Send"

		// 1. 创建 HTTP 请求
		req, err := http.NewRequestWithContext(
			ctx,
			http.MethodPost,
			handlerURL,
			bytes.NewReader(data),
		)
		if err != nil {
			return fault.OpError{
				Op:    Op,
				Err:   ErrRequestBuild,
				Retry: config.RetryForbidden,
			}
		}

		// 3. 设置请求头
		req.Header.Set("Content-Type", "application/json")

		// 4. 发送请求
		resp, err := r.client.Do(req)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return fault.OpError{
					Op:    Op,
					Err:   ErrTimeout,
					Retry: config.RetryAllowed,
				}
			}
			return fault.OpError{
				Op:    Op,
				Err:   ErrRequest,
				Retry: config.RetryAllowed,
			}
		}
		defer resp.Body.Close()

		// 5. 检查 HTTP 状态码
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fault.OpError{
				Op:    Op,
				Err:   fmt.Errorf("%w: status code %d", ErrBadStatus, resp.StatusCode),
				Retry: config.RetryForbidden,
			}
		}

		return nil
	}
}

// RemoteClient 是远程生产者 / 消费者一侧的参考实现：AddEvent 和 HandleResult
// 的名字、参数和返回值都和中间件的应用服务一致，但内部是 HTTP 请求。
//
// NOTE 这只是写在中间件仓库里的示例，仅供参考：远程生产者 / 消费者的代码不在这个仓库里，
// 也不会 import 这里的包。真要给远程侧使用，需要把 dto.AddEventIn / AddEventOut /
// HandleResultIn / HandleResultOut 这些定义搬过去（或者拆成两边都能引用的公共包）。
type RemoteClient struct {
	client  *http.Client
	baseURL string
}

func NewRemoteClient(client *http.Client, baseURL string) *RemoteClient {
	return &RemoteClient{
		client:  client,
		baseURL: strings.TrimRight(baseURL, "/"),
	}
}

// AddEvent 与 app.SubmitService.AddEvent 签名一致，实际通过 HTTP POST /events 提交事件。
func (c *RemoteClient) AddEvent(
	ctx context.Context,
	eventGroupID event_group_id.EventGroupID,
	seq int,
	end bool,
	payload []byte,
) (types.EventID, error) {
	var out dto.AddEventOut
	err := c.post(
		ctx,
		"RemoteClient.AddEvent",
		"/events",
		dto.AddEventIn{
			QueueID:   eventGroupID.QueueID,
			GroupName: eventGroupID.GroupName,
			Seq:       seq,
			End:       end,
			Payload:   payload,
		},
		&out,
	)
	if err != nil {
		return "", err
	}
	return out.EventID, nil
}

// HandleResult 与 app.ApplyResultService.HandleResult 签名一致，实际通过 HTTP POST /results 回写结果。
func (c *RemoteClient) HandleResult(
	ctx context.Context,
	res result.Result,
) (state.State, error) {
	var out dto.HandleResultOut
	err := c.post(
		ctx,
		"RemoteClient.HandleResult",
		"/results",
		dto.HandleResultIn{
			QueueID:   res.QueueID,
			GroupName: res.GroupName,
			Success:   res.Success,
		},
		&out,
	)
	if err != nil {
		return 0, err
	}
	return out.State, nil
}

func (c *RemoteClient) post(
	ctx context.Context,
	op string,
	path string,
	in any,
	out any,
) error {
	body, err := json.Marshal(in)
	if err != nil {
		return fault.OpError{
			Op:    op,
			Err:   fmt.Errorf("%w: %v", ErrEncode, err),
			Retry: config.RetryForbidden,
		}
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		c.baseURL+path,
		bytes.NewReader(body),
	)
	if err != nil {
		return fault.OpError{
			Op:    op,
			Err:   ErrRequestBuild,
			Retry: config.RetryForbidden,
		}
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fault.OpError{
				Op:    op,
				Err:   ErrTimeout,
				Retry: config.RetryAllowed,
			}
		}
		return fault.OpError{
			Op:    op,
			Err:   ErrRequest,
			Retry: config.RetryAllowed,
		}
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fault.OpError{
			Op:    op,
			Err:   fmt.Errorf("%w: status code %d", ErrBadStatus, resp.StatusCode),
			Retry: config.RetryForbidden,
		}
	}

	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fault.OpError{
			Op:    op,
			Err:   ErrDecode,
			Retry: config.RetryForbidden,
		}
	}

	return nil
}
