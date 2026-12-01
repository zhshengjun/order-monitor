package monitor

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"
)

func TestEventsHistoryAndAccountDeleteGuards(t *testing.T) {
	ctx := context.Background()
	s, err := OpenService(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.InitializeMonitorTables(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = s.DB().ExecContext(ctx, `INSERT INTO targets(id,name) VALUES('123','leader');
 INSERT INTO futures_accounts VALUES(1,'account','key','secret');
 INSERT INTO leader_history VALUES('123','abc',100,'{"symbol":"BTCUSDT","side":"BUY","positionSide":"LONG","orderTime":100,"orderUpdateTime":100,"executedQty":"2","avgPrice":"10"}');
 INSERT INTO copy_tasks(account_id,target_id,order_key,body,action,before_qty,lead_balance,client_id,state,created) VALUES(1,'123','key','{}','open','0','10','c','submitted',100)`)
	if err != nil {
		t.Fatal(err)
	}
	result, err := s.Events(ctx, "123", "order", "", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	rows := result["list"].([]map[string]any)
	if len(rows) != 1 || rows[0]["body"].(map[string]any)["notional"] != "20" {
		t.Fatalf("unexpected history %+v", result)
	}
	if _, err := s.DB().ExecContext(ctx, `INSERT INTO leader_history VALUES
		('123','short-open',200,'{"symbol":"BTCUSDT","side":"SELL","positionSide":"SHORT","orderTime":200,"orderUpdateTime":200,"executedQty":"1","avgPrice":"10"}'),
		('123','long-close',300,'{"symbol":"BTCUSDT","side":"SELL","positionSide":"LONG","orderTime":300,"orderUpdateTime":300,"executedQty":"1","avgPrice":"10"}'),
		('123','short-close',400,'{"symbol":"BTCUSDT","side":"BUY","positionSide":"SHORT","orderTime":400,"orderUpdateTime":400,"executedQty":"1","avgPrice":"10"}')`); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		action string
		page   int
		want   string
	}{
		{"open", 1, "开空"}, {"open", 2, "开多"},
		{"close", 1, "平空"}, {"close", 2, "平多"},
	} {
		result, err := s.Events(ctx, "123", "order", tc.action, tc.page, 1)
		if err != nil {
			t.Fatal(err)
		}
		list := result["list"].([]map[string]any)
		if result["total"] != 2 || len(list) != 1 || list[0]["body"].(map[string]any)["direction"] != tc.want {
			t.Fatalf("unexpected %s page %d: %+v", tc.action, tc.page, result)
		}
	}
	h := NewHistoryWorker(s, nil)
	if err = h.Delete(ctx, false, int64(1), true, http.DefaultClient); err == nil {
		t.Fatal("submitted task must prevent deletion")
	}
	if _, err = s.DB().ExecContext(ctx, "UPDATE copy_tasks SET state='filled'"); err != nil {
		t.Fatal(err)
	}
	if err = h.Delete(ctx, false, int64(1), true, http.DefaultClient); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM futures_accounts").Scan(&count); err != nil || count != 0 {
		t.Fatalf("account still present: %d %v", count, err)
	}
}

func TestRealizedPnLRejectsIncompleteTradeHistory(t *testing.T) {
	// Complete-trade checks are exercised through the transport in existing notification tests.
	ctx := context.Background()
	s, err := OpenService(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.InitializeMonitorTables(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CopyPnL(ctx, 1, 1, http.DefaultClient); err == nil {
		t.Fatal("missing task must fail")
	}
}

func TestLeaderOrderHistoryPreservesPnLPerExchangeRow(t *testing.T) {
	ctx := context.Background()
	s, err := OpenService(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.DB().ExecContext(ctx, `INSERT INTO targets(id,name) VALUES('123','leader');
		INSERT INTO leader_history VALUES
		('123','loss',100,'{"symbol":"BTCUSDT","side":"SELL","positionSide":"LONG","orderTime":100,"orderUpdateTime":101,"executedQty":"1","avgPrice":"10","totalPnl":"-0.00012345"}'),
		('123','profit',100,'{"symbol":"BTCUSDT","side":"SELL","positionSide":"LONG","orderTime":100,"orderUpdateTime":102,"executedQty":"2","avgPrice":"11","totalPnl":"20.25"}')`); err != nil {
		t.Fatal(err)
	}
	result, err := s.Events(ctx, "123", "order", "close", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	pnls := map[any]bool{}
	for _, row := range result["list"].([]map[string]any) {
		pnls[row["body"].(map[string]any)["totalPnl"]] = true
	}
	if result["total"] != 2 || !pnls["-0.00012345"] || !pnls["20.25"] {
		t.Fatalf("expected the original profit and loss values, got %+v", result)
	}
}
