package monitor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"order-monitor/internal/exchange"
	"strconv"
	"sync"
	"time"
)

type HistoryWorker struct {
	store  *Service
	source *exchange.LeaderClient
	mu     sync.Mutex // Serializes history work and changes to the active set.
	// gate protects poll admission, independently of history page requests.
	gate       sync.Mutex
	active     map[string]bool
	pollResume chan struct{}
	polling    map[string]bool
}

func NewHistoryWorker(store *Service, source *exchange.LeaderClient) *HistoryWorker {
	return &HistoryWorker{
		store: store, source: source,
		active: make(map[string]bool), polling: make(map[string]bool),
	}
}
func (h *HistoryWorker) Active(target string) bool {
	h.gate.Lock()
	defer h.gate.Unlock()
	return h.active[target]
}
func (h *HistoryWorker) Refresh(ctx context.Context, target string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	tx, err := h.store.DB().BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var enabled bool
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM targets WHERE id=? AND enabled=1)", target).Scan(&enabled); err != nil {
		return err
	}
	if !enabled {
		return InputError("请先开启该带单员的监听")
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM leader_history_stage WHERE target=?", target); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO leader_history_sync(target,page,complete,total,next_check,error,last_batch,failures,started_at) VALUES(?,1,0,0,0,'','',0,?) ON CONFLICT(target) DO UPDATE SET page=1,complete=0,total=0,next_check=0,error='',last_batch='',failures=0,started_at=excluded.started_at`, target, time.Now().UnixMilli()); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	h.gate.Lock()
	if h.pollResume == nil {
		h.pollResume = make(chan struct{})
	}
	h.active[target] = true
	h.gate.Unlock()
	return nil
}

// beginPoll waits for history to finish, then reserves a whole polling round.
func (h *HistoryWorker) beginPoll(ctx context.Context, target string) (func(), error) {
	for ctx.Err() == nil {
		h.gate.Lock()
		resumed := h.pollResume
		if resumed == nil {
			h.polling[target] = true
			h.gate.Unlock()
			return func() {
				h.gate.Lock()
				defer h.gate.Unlock()
				delete(h.polling, target)
			}, nil
		}
		h.gate.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-resumed:
		}
	}
	return nil, ctx.Err()
}

// finishRefresh releases the poll gate after completion, cancellation or deletion.
// The caller holds h.mu.
func (h *HistoryWorker) finishRefresh(target string) {
	h.gate.Lock()
	defer h.gate.Unlock()
	delete(h.active, target)
	if len(h.active) == 0 && h.pollResume != nil {
		close(h.pollResume)
		h.pollResume = nil
	}
}

func (h *HistoryWorker) page(ctx context.Context, target string) error {
	h.gate.Lock()
	polling := len(h.polling) > 0
	h.gate.Unlock()
	if polling {
		return nil
	}
	var page, failures int
	var next float64
	var prior string
	err := h.store.DB().QueryRowContext(ctx, "SELECT page,next_check,failures,last_batch FROM leader_history_sync WHERE target=?", target).Scan(&page, &next, &failures, &prior)
	if err != nil {
		return err
	}
	if next > float64(time.Now().UnixMilli())/1000 {
		return nil
	}
	batch, err := h.source.BackfillHistory(ctx, target, page, 100)
	if errors.Is(err, exchange.ErrLeaderBudgetBusy) {
		return nil
	}
	if err == nil {
		err = h.savePage(ctx, target, page, prior, batch)
	}
	if err != nil {
		failures++
		delays := [...]int{3, 5, 10, 60, 120, 240, 480, 900}
		delay := delays[min(failures-1, len(delays)-1)]
		_, saveErr := h.store.DB().ExecContext(ctx, "UPDATE leader_history_sync SET error=?,next_check=?,failures=? WHERE target=?", err.Error(), float64(time.Now().UnixMilli())/1000+float64(delay), failures, target)
		return errors.Join(err, saveErr)
	}
	if len(batch.Fills) == 0 {
		h.finishRefresh(target)
	}
	return nil
}
func (h *HistoryWorker) savePage(ctx context.Context, target string, page int, prior string, batch LeaderPage) error {
	total, err := strconv.Atoi(batch.Total.String())
	if err != nil || total < 0 {
		return errors.New("历史总数无效")
	}
	keys := make([]string, 0, len(batch.Fills))
	for _, fill := range batch.Fills {
		k, err := HistoryIdentity(fill)
		if err != nil {
			return err
		}
		keys = append(keys, k)
	}
	fingerprint := ""
	if len(keys) > 0 {
		raw, _ := json.Marshal(keys)
		sum := sha256.Sum256(raw)
		fingerprint = hex.EncodeToString(sum[:])
	}
	if page > 1 && fingerprint != "" && fingerprint == prior {
		return errors.New("上游连续返回相同的历史页面，请检查分页接口；同步未完成")
	}
	tx, err := h.store.DB().BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for i, fill := range batch.Fills {
		raw, err := json.Marshal(fill)
		if err != nil {
			return err
		}
		stamp, err := strconv.ParseInt(fill.Created.String(), 10, 64)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT OR REPLACE INTO leader_history_stage VALUES(?,?,?,?)", target, keys[i], stamp, string(raw)); err != nil {
			return err
		}
	}
	complete := len(batch.Fills) == 0
	if complete {
		// Live polling already writes raw fills to the staging table during a
		// sync. The records table contains grouped execution signals instead.
		for _, query := range []string{"DELETE FROM leader_history WHERE target=?", "INSERT INTO leader_history SELECT * FROM leader_history_stage WHERE target=?", "DELETE FROM leader_history_stage WHERE target=?"} {
			if _, err = tx.ExecContext(ctx, query, target); err != nil {
				return err
			}
		}
	}
	next := page + 1
	delay := exchange.BackfillRequestSpacing.Seconds()
	if complete {
		next = 1
		delay = 3600
	}
	now := float64(time.Now().UnixMilli()) / 1000
	_, err = tx.ExecContext(ctx, "UPDATE leader_history_sync SET page=?,complete=?,total=?,next_check=?,error='',updated=?,last_batch=?,failures=0 WHERE target=?", next, complete, total, now+delay, now, fingerprint, target)
	if err != nil {
		return err
	}
	return tx.Commit()
}
func (h *HistoryWorker) Run(ctx context.Context) {
	for ctx.Err() == nil {
		h.mu.Lock()
		for target := range h.active {
			var enabled bool
			err := h.store.DB().QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM targets WHERE id=? AND enabled=1)", target).Scan(&enabled)
			if err != nil {
				fmt.Printf("history: %v\n", err)
			} else if !enabled {
				h.finishRefresh(target)
			} else if err = h.page(ctx, target); err != nil {
				fmt.Printf("history: %v\n", err)
			}
		}
		h.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}
