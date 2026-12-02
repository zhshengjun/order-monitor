package exchange

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type leaderRequestPriority uint8

const (
	normalLeaderRequest leaderRequestPriority = iota
	liveLeaderRequest
	backfillLeaderRequest

	// Local pacing for the web endpoint, whose upstream quota is unpublished.
	leaderRequestSpacing    = 250 * time.Millisecond
	liveOrderRequestSpacing = 2 * time.Second
	// BackfillRequestSpacing is the minimum time between history backfill requests.
	BackfillRequestSpacing = 5 * time.Second
)

var ErrLeaderBudgetBusy = errors.New("leader request budget is busy")

type leaderRequestBudget struct {
	mu           sync.Mutex
	next         time.Time
	liveNext     time.Time
	backfillNext time.Time
	cooldown     time.Time
	liveWaiting  int
}

func (b *leaderRequestBudget) acquire(ctx context.Context, priority leaderRequestPriority) error {
	if priority == liveLeaderRequest {
		b.mu.Lock()
		b.liveWaiting++
		b.mu.Unlock()
		defer func() {
			b.mu.Lock()
			b.liveWaiting--
			b.mu.Unlock()
		}()
	}

	for ctx.Err() == nil {
		b.mu.Lock()
		now := time.Now()
		ready := b.next
		coolingDown := b.cooldown.After(now)
		if b.cooldown.After(ready) {
			ready = b.cooldown
		}
		if priority == liveLeaderRequest && b.liveNext.After(ready) {
			ready = b.liveNext
		}
		wait := ready.Sub(now)
		priorityBlocked := b.liveWaiting > 0 && (priority == backfillLeaderRequest ||
			(priority == normalLeaderRequest && !b.liveNext.After(now)))
		backfillBlocked := priority == backfillLeaderRequest && b.backfillNext.After(now)
		if wait <= 0 && !priorityBlocked && !backfillBlocked {
			b.next = now.Add(leaderRequestSpacing)
			if priority == liveLeaderRequest {
				b.liveNext = now.Add(liveOrderRequestSpacing)
			}
			if priority == backfillLeaderRequest {
				b.backfillNext = now.Add(BackfillRequestSpacing)
			}
			b.mu.Unlock()
			return nil
		}
		b.mu.Unlock()

		if priority == backfillLeaderRequest {
			return ErrLeaderBudgetBusy
		}
		if priority == normalLeaderRequest && coolingDown {
			return errors.New("leader API is cooling down after rate limiting")
		}
		timer := time.NewTimer(max(wait, 25*time.Millisecond))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

func (b *leaderRequestBudget) observe(priority leaderRequestPriority, status int, retryAfter, code, message string) {
	now := time.Now()
	var until time.Time
	message = strings.ToLower(message)
	switch {
	case status == http.StatusTeapot:
		until = now.Add(2 * time.Minute)
	case priority == backfillLeaderRequest && status == http.StatusOK && code == "11012005":
		until = now.Add(3 * time.Second)
	case status == http.StatusTooManyRequests, code == "-1003", code == "11012005",
		strings.Contains(message, "too many requests"),
		strings.Contains(message, "rate limit exceeded"),
		strings.Contains(message, "请求过于频繁"),
		strings.Contains(message, "请求次数过多"):
		until = now.Add(time.Minute)
	default:
		return
	}
	retryAfter = strings.TrimSpace(retryAfter)
	if seconds, err := strconv.ParseUint(retryAfter, 10, 32); err == nil && seconds > 0 {
		until = now.Add(time.Duration(seconds) * time.Second)
	} else if date, err := http.ParseTime(retryAfter); err == nil && date.After(now) {
		until = date
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if until.After(b.cooldown) {
		b.cooldown = until
	}
}
