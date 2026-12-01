package exchange

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"
)

const leaderAPI = "/bapi/futures/v1/friendly/future/copy-trade/"

type LeaderClient struct {
	client      *http.Client
	base        string
	historyLock sync.Mutex
	historyNext map[string]time.Time
	budget      leaderRequestBudget
}

func NewLeaderClient(client *http.Client, base string) (*LeaderClient, error) {
	u, err := url.Parse(base)
	if client == nil || err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" {
		return nil, errors.New("leader API requires an HTTP client and an HTTPS origin")
	}
	return &LeaderClient{client: client, base: base, historyNext: map[string]time.Time{}}, nil
}

func (c *LeaderClient) Detail(ctx context.Context, portfolio string) (LeaderDetail, error) {
	var detail LeaderDetail
	query := url.Values{"portfolioId": {portfolio}}
	err := c.request(ctx, "lead-portfolio/detail?"+query.Encode(), nil, &detail)
	if err == nil && (detail.ID != portfolio || detail.MarginBalance == "") {
		err = errors.New("invalid leader portfolio detail")
		ReportLeaderFailure(ctx, http.MethodGet, "lead-portfolio/detail", err)
	}
	return detail, err
}

func (c *LeaderClient) History(ctx context.Context, portfolio string, page, size int) (LeaderPage, error) {
	return c.history(ctx, portfolio, page, size, liveLeaderRequest)
}

// BackfillHistory sends a page only when the shared budget has spare capacity.
func (c *LeaderClient) BackfillHistory(ctx context.Context, portfolio string, page, size int) (LeaderPage, error) {
	return c.history(ctx, portfolio, page, size, backfillLeaderRequest)
}

func (c *LeaderClient) history(ctx context.Context, portfolio string, page, size int, priority leaderRequestPriority) (LeaderPage, error) {
	var history LeaderPage
	if portfolio == "" || page < 1 || size < 1 || size > 100 {
		return history, errors.New("invalid leader history request")
	}
	// Live polling retains its per-portfolio pacing. Backfill uses spare
	// shared capacity and its own per-page delay in the history worker.
	if wait := c.historyWait(portfolio); priority == liveLeaderRequest && wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return history, ctx.Err()
		case <-timer.C:
		}
	}
	body, err := json.Marshal(struct {
		Portfolio string `json:"portfolioId"`
		Page      int    `json:"pageNumber"`
		Size      int    `json:"pageSize"`
	}{portfolio, page, size})
	if err != nil {
		return history, err
	}
	err = c.requestWithPriority(ctx, "lead-portfolio/order-history", body, &history, priority)
	if priority == liveLeaderRequest {
		c.historyLock.Lock()
		c.historyNext[portfolio] = time.Now().Add(2 * time.Second)
		c.historyLock.Unlock()
	}
	if err == nil && (history.Fills == nil || history.Total == "") {
		err = errors.New("invalid leader history page")
		ReportLeaderFailure(ctx, http.MethodPost, "lead-portfolio/order-history", err)
	}
	return history, err
}

// historyWait returns how long the caller must wait before the next request
// for this portfolio is allowed.
func (c *LeaderClient) historyWait(portfolio string) time.Duration {
	c.historyLock.Lock()
	defer c.historyLock.Unlock()
	if c.historyNext == nil {
		c.historyNext = map[string]time.Time{}
	}
	wait := time.Until(c.historyNext[portfolio])
	if wait < 0 {
		return 0
	}
	return wait
}

func (c *LeaderClient) request(ctx context.Context, path string, data []byte, dest any) error {
	return c.requestWithPriority(ctx, path, data, dest, normalLeaderRequest)
}

func (c *LeaderClient) requestWithPriority(ctx context.Context, path string, data []byte, dest any, priority leaderRequestPriority) (requestErr error) {
	method := http.MethodGet
	if data != nil {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+leaderAPI+path, bytes.NewReader(data))
	if err != nil {
		return errors.New("invalid leader API request")
	}
	req.Header.Set("Content-Type", "application/json")
	if path != "lead-portfolio/order-history" {
		req.Header.Set("clienttype", "web")
		req.Header.Set("User-Agent", "Mozilla/5.0 OrderMonitor/1.0")
	}
	if err := c.budget.acquire(ctx, priority); err != nil {
		return err
	}
	defer func() { ReportLeaderFailure(ctx, method, path, requestErr) }()
	response, err := c.client.Do(req)
	if err != nil {
		return errors.New("leader API transport failed")
	}
	defer response.Body.Close()
	retryAfter := response.Header.Get("Retry-After")
	decoder := json.NewDecoder(io.LimitReader(response.Body, 8_000_000))
	var payload struct {
		Success bool            `json:"success"`
		Code    json.RawMessage `json:"code"`
		Message string          `json:"message"`
		Msg     string          `json:"msg"`
		Data    json.RawMessage `json:"data"`
	}
	decodeErr := decoder.Decode(&payload)
	code := string(payload.Code)
	if len(code) > 0 && code[0] == '"' {
		_ = json.Unmarshal(payload.Code, &code)
	}
	message := payload.Message
	if message == "" {
		message = payload.Msg
	}
	isFailure := response.StatusCode != http.StatusOK || !payload.Success || code != "000000"
	if isFailure {
		c.budget.observe(response.StatusCode, retryAfter, code, message)
	}
	if response.StatusCode != http.StatusOK || (decodeErr == nil && isFailure && code != "") {
		return LeaderError{Status: response.StatusCode, Code: code, RetryAfter: retryAfter, Message: message}
	}
	if decodeErr != nil || len(payload.Data) == 0 || string(payload.Data) == "null" || isFailure {
		return errors.New("invalid leader API response")
	}
	if json.Unmarshal(payload.Data, dest) != nil {
		return errors.New("invalid leader API response data")
	}
	return nil
}
