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
	"sync"

	"github.com/SumengQAQ/light-mq/internal/config"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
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

// RemoteResultReporter 通过 HTTP POST 把处理结果回写到中间件的 HandleResult 路由。
//
// NOTE 这只是写在中间件仓库里的一个示例：远程消费者的代码不在这个仓库里，也不会 import 这里的包。
// 真要给远程消费者用，得在消费者那边另外写一套实现，并把 dto.HandleResultIn / HandleResultOut
// 这些通用定义搬过去（或者拆成两边都能引用的公共包）。
// 当前项目聚焦中间件本身，消费端不做实现。
type RemoteResultReporter struct {
	client *http.Client
	url    string
}

func NewRemoteResultReporter(client *http.Client, url string) RemoteResultReporter {
	return RemoteResultReporter{client: client, url: url}
}

func (r RemoteResultReporter) Report(
	ctx context.Context,
	res result.Result,
) (state.State, error) {
	const Op = "RemoteResultReporter.Report"

	body, err := json.Marshal(dto.HandleResultIn{
		QueueID:   res.QueueID,
		GroupName: res.GroupName,
		Success:   res.Success,
	})
	if err != nil {
		return 0, fault.OpError{
			Op:    Op,
			Err:   fmt.Errorf("%w: %v", ErrEncode, err),
			Retry: config.RetryForbidden,
		}
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		r.url,
		bytes.NewReader(body),
	)
	if err != nil {
		return 0, fault.OpError{
			Op:    Op,
			Err:   ErrRequestBuild,
			Retry: config.RetryForbidden,
		}
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := r.client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return 0, fault.OpError{
				Op:    Op,
				Err:   ErrTimeout,
				Retry: config.RetryAllowed,
			}
		}
		return 0, fault.OpError{
			Op:    Op,
			Err:   ErrRequest,
			Retry: config.RetryAllowed,
		}
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fault.OpError{
			Op:    Op,
			Err:   fmt.Errorf("%w: status code %d", ErrBadStatus, resp.StatusCode),
			Retry: config.RetryForbidden,
		}
	}

	var out dto.HandleResultOut
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return 0, fault.OpError{
			Op:    Op,
			Err:   ErrDecode,
			Retry: config.RetryForbidden,
		}
	}

	return out.State, nil
}

// NewRemoteEventSubmitter 通过 HTTP POST /events 把事件提交给中间件。
//
// NOTE 这只是写在中间件仓库里的一个示例：远程生产者的代码不在这个仓库里，也不会 import 这里的包。
// 真要给远程生产者用，得在生产者那边另外写一套实现，并把 dto.AddEventIn / AddEventOut
// 这些通用定义搬过去（或者拆成两边都能引用的公共包）。
func NewRemoteEventSubmitter(client *http.Client, url string) port.EventSubmitter {
	return func(
		ctx context.Context,
		eventGroupID event_group_id.EventGroupID,
		seq int,
		end bool,
		payload []byte,
	) (types.EventID, error) {
		const Op = "RemoteEventSubmitter.AddEvent"

		body, err := json.Marshal(dto.AddEventIn{
			QueueID:   eventGroupID.QueueID,
			GroupName: eventGroupID.GroupName,
			Seq:       seq,
			End:       end,
			Payload:   payload,
		})
		if err != nil {
			return "", fault.OpError{
				Op:    Op,
				Err:   fmt.Errorf("%w: %v", ErrEncode, err),
				Retry: config.RetryForbidden,
			}
		}

		req, err := http.NewRequestWithContext(
			ctx,
			http.MethodPost,
			url,
			bytes.NewReader(body),
		)
		if err != nil {
			return "", fault.OpError{
				Op:    Op,
				Err:   ErrRequestBuild,
				Retry: config.RetryForbidden,
			}
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := client.Do(req)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return "", fault.OpError{
					Op:    Op,
					Err:   ErrTimeout,
					Retry: config.RetryAllowed,
				}
			}
			return "", fault.OpError{
				Op:    Op,
				Err:   ErrRequest,
				Retry: config.RetryAllowed,
			}
		}
		defer resp.Body.Close()

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return "", fault.OpError{
				Op:    Op,
				Err:   fmt.Errorf("%w: status code %d", ErrBadStatus, resp.StatusCode),
				Retry: config.RetryForbidden,
			}
		}

		var out dto.AddEventOut
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return "", fault.OpError{
				Op:    Op,
				Err:   ErrDecode,
				Retry: config.RetryForbidden,
			}
		}

		return out.EventID, nil
	}
}
