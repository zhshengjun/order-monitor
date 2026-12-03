package copy

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"order-monitor/internal/exchange"
	"order-monitor/internal/store"
)

type staleDetail struct{ balance string }

func (s staleDetail) Detail(_ context.Context, _ string) (exchange.LeaderDetail, error) {
	return exchange.LeaderDetail{ID: "kol", MarginBalance: json.Number(s.balance)}, nil
}

func leaderBalanceTask() PendingCopy {
	stamp := json.Number(fmt.Sprint(time.Now().UnixMilli()))
	task := PendingCopy{ID: 1, AccountID: 1, Target: "kol", Action: "open", LeaderBalance: "100", Created: time.Now().UnixMilli(), Multiplier: "1"}
	task.Body.LeaderFill = LeaderFill{Symbol: "BTCUSDT", Side: "BUY", PositionSide: "LONG", Quantity: "1", Price: "100", Created: stamp, Updated: stamp}
	return task
}

func TestRecentLeaderBalanceIsReusedAndStaleOneRefetched(t *testing.T) {
	ctx := context.Background()
	s, err := OpenService(ctx, filepath.Join(t.TempDir(), "lb.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.DB().ExecContext(ctx, `INSERT INTO targets(id,name,balance,balance_time) VALUES('kol','KOL','200',?)`, time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	task := leaderBalanceTask()
	client := fakeFutures(t, `[{"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"0"}]`)
	prepared, err := s.preparePending(ctx, task, client, staleDetail{"999"})
	if err != nil {
		t.Fatal(err)
	}
	if prepared.LeaderBalance != "200" {
		t.Fatalf("recent saved balance should be reused, got %s", prepared.LeaderBalance)
	}
	// A balance just inside the one-minute window is still reused.
	if _, err = s.DB().ExecContext(ctx, "UPDATE targets SET balance_time=?", time.Now().Add(-50*time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if prepared, err = s.preparePending(ctx, task, client, staleDetail{"999"}); err != nil || prepared.LeaderBalance != "200" {
		t.Fatalf("50s old balance should be reused: %s %v", prepared.LeaderBalance, err)
	}
	if _, err = s.DB().ExecContext(ctx, "UPDATE targets SET balance_time=?", time.Now().Add(-90*time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	prepared, err = s.preparePending(ctx, task, client, staleDetail{"999"})
	if err != nil {
		t.Fatal(err)
	}
	if prepared.LeaderBalance != "999" {
		t.Fatalf("stale saved balance should be refreshed, got %s", prepared.LeaderBalance)
	}
	var stored string
	var savedAt int64
	if err = s.DB().QueryRowContext(ctx, "SELECT balance,balance_time FROM targets WHERE id='kol'").Scan(&stored, &savedAt); err != nil {
		t.Fatal(err)
	}
	if stored != "999" || savedAt == 0 {
		t.Fatalf("balance=%s balance_time=%d", stored, savedAt)
	}
}

func TestPrepareCopyPositionMarginLimit(t *testing.T) {
	ctx := context.Background()
	s, err := OpenService(ctx, filepath.Join(t.TempDir(), "limit.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	limit := "101"
	account := store.AccountInput{Name: "follower", Key: "key", Secret: "secret", PositionMarginLimitPct: &limit}
	if err := s.SaveAccount(ctx, account); err == nil {
		t.Fatal("accepted a limit above 100%")
	}
	limit = "0.5"
	if err := s.SaveAccount(ctx, account); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveAccount(ctx, store.AccountInput{Name: "unlimited", Key: "key2", Secret: "secret2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().ExecContext(ctx, `INSERT INTO targets(id,name,balance,balance_time) VALUES('kol','KOL','100',?)`, time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	task := leaderBalanceTask()
	for _, tc := range []struct {
		name, positions, quantity, message string
	}{
		{"new", `[]`, "4.995", ""},
		{"add", `[{"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"1","positionInitialMargin":"10"}]`, "3.996", ""},
		{"full", `[{"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"5","positionInitialMargin":"50"}]`, "", "当前持仓已达到保证金上限"},
		{"below minimum", `[{"symbol":"BTCUSDT","positionSide":"LONG","positionAmt":"5","positionInitialMargin":"49.9"}]`, "", "单持仓保证金剩余额度不足最小下单量"},
		{"missing margin", `[{"symbol":"BTCUSDT","positionSide":"LONG","positionAmt":"1"}]`, "", "未获取到有效的当前持仓初始保证金"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := s.preparePending(ctx, task, fakeFutures(t, tc.positions), nil)
			if tc.message != "" {
				if err == nil || err.Error() != tc.message {
					t.Fatalf("got %v, want %s", err, tc.message)
				}
			} else if err != nil || plan.Order.Quantity != tc.quantity {
				t.Fatalf("got quantity %q, err %v, want %s", plan.Order.Quantity, err, tc.quantity)
			}
		})
	}
	task.AccountID = 2
	plan, err := s.preparePending(ctx, task, fakeFutures(t, `[]`), nil)
	if err != nil || plan.Order.Quantity != "99.900" {
		t.Fatalf("unlimited account: quantity %q, err %v", plan.Order.Quantity, err)
	}

}
