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
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/subscription"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/dto"
	"github.com/SumengQAQ/light-mq/internal/fault"
)

type RemoteConsumerGateway struct {
	client *http.Client
	hosts  []string
}

type requestResult struct {
	DTO dto.SubscriptionDTO
	Err error
}

func (r RemoteConsumerGateway) GetSubscriptions(
	ctx context.Context,
) ([]subscription.HandlerSubscription, error) {
	const Op = "RemoteConsumerGateway.GetSubscriptions"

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

			var result dto.SubscriptionDTO

			if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
				resultChan <- requestResult{
					Err: fmt.Errorf("try to decode but fail: %w", ErrDecode),
				}
			} else {
				resultChan <- requestResult{DTO: result}
			}
		}(host)
	}

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	var subscriptions []dto.SubscriptionDTO
	var errs []error

	for result := range resultChan {
		if result.Err != nil {
			errs = append(errs, result.Err)
		} else {
			subscriptions = append(subscriptions, result.DTO)
		}
	}

	if len(errs) > 0 {
		return nil, fault.OpError{
			Op:    Op,
			Err:   errors.Join(errs...),
			Retry: config.RetryForbidden,
		}
	}

	result := make([]subscription.HandlerSubscription, 0, len(subscriptions))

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

		result = append(result, subscription.HandlerSubscription{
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

	return result, nil
}

func (r RemoteConsumerGateway) Send(handlerURL string) func(context.Context, any) error {
	return func(ctx context.Context, data any) error {
		const Op = "RemoteGateway.Send"

		// 1. 序列化 JSON
		body, err := json.Marshal(data)
		if err != nil {
			return fault.OpError{
				Op:    Op,
				Err:   fmt.Errorf("%w: %v", ErrEncode, err),
				Retry: config.RetryForbidden,
			}
		}

		// 2. 创建 HTTP 请求
		req, err := http.NewRequestWithContext(
			ctx,
			http.MethodPost,
			handlerURL,
			bytes.NewReader(body),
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
