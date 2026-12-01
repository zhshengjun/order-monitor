package monitor

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	"order-monitor/internal/store"
)

type ExchangeFailure struct {
	Route  string
	Reason string
}

// ExchangeAlertReporter tracks consecutive completed responses by HTTP method
// and endpoint. Only qualified failures reach the asynchronous outbox worker.
func ExchangeAlertReporter(failures chan<- ExchangeFailure) func(route, reason string) {
	type streak struct {
		failures int
		notifyAt time.Time
	}
	var mu sync.Mutex
	streaks := make(map[string]streak)
	return func(route, reason string) {
		mu.Lock()
		defer mu.Unlock()
		if reason == "" {
			delete(streaks, route)
			return
		}
		state := streaks[route]
		state.failures = min(state.failures+1, 3)
		now := time.Now()
		if state.failures == 3 && !now.Before(state.notifyAt) {
			select {
			case failures <- ExchangeFailure{Route: route, Reason: reason}:
				state.notifyAt = now.Add(15 * time.Minute)
			default:
				log.Printf("Binance 接口异常通知队列已满 %s: %s", route, reason)
			}
		}
		streaks[route] = state
	}
}

func (s *Service) RunExchangeAlerts(ctx context.Context, failures <-chan ExchangeFailure) {
	for {
		select {
		case <-ctx.Done():
			return
		case failure, ok := <-failures:
			if !ok {
				return
			}
			if err := s.queueExchangeFailure(ctx, failure, time.Now()); err != nil && ctx.Err() == nil {
				log.Printf("记录 Binance 接口异常失败 %s: %v", failure.Route, err)
			}
		}
	}
}

// Use events for transient request failures. They remain visible in history
// without leaving unresolved entries for routes that are rarely called.
func (s *Service) queueExchangeFailure(ctx context.Context, failure ExchangeFailure, now time.Time) error {
	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	target := "binance-api:" + failure.Route
	body, err := json.Marshal(map[string]string{
		"severity": store.SeverityWarning, "title": "Binance 接口异常", "message": failure.Route + " · " + failure.Reason, "reason": failure.Reason,
	})
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO events(target,name,kind,body,stamp,historical) VALUES(?,'Binance 接口异常','alert',?,?,0)`, target, string(body), now.UnixMilli())
	if err != nil {
		return err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return err
	}
	if err = store.QueueEventSeverity(ctx, tx, id, store.SeverityWarning); err != nil {
		return err
	}
	return tx.Commit()
}
