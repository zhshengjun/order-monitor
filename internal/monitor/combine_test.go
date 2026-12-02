package monitor

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"order-monitor/internal/domain"
)

func TestNotificationTextTrimsDerivedPrice(t *testing.T) {
	body := map[string]any{
		"symbol": "ETHUSDT", "side": "BUY", "positionSide": "LONG",
		"executedQty": "2.227", "avgPrice": "1697.0700000000000000000000000000000000000000",
		"notional": "3779.37489", "totalPnl": "0", "baseAsset": "ETH", "quoteAsset": "USDT",
	}
	_, text := notificationText("Eth孙满仓", "order", 0, body)
	if strings.Contains(text, "1697.070000") {
		t.Fatalf("long price not trimmed:\n%s", text)
	}
	if !strings.Contains(text, "均价：1697.07 USDT") || !strings.Contains(text, "数量：2.227 ETH") {
		t.Fatalf("unexpected text:\n%s", text)
	}
}

func TestCombineBatchCollapsesSameOrderFills(t *testing.T) {
	s, err := OpenService(context.Background(), filepath.Join(t.TempDir(), "combine.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	if _, err = s.DB().ExecContext(ctx, `INSERT INTO targets(id,name) VALUES('kol','KOL');
		INSERT OR REPLACE INTO settings(id,value) VALUES(1,'{"bark_enabled":true}')`); err != nil {
		t.Fatal(err)
	}
	base := map[string]any{"symbol": "ETHUSDT", "side": "BUY", "positionSide": "LONG", "orderTime": 1000, "orderUpdateTime": 1000, "baseAsset": "ETH", "quoteAsset": "USDT", "executedQty": "1", "avgPrice": "1000", "notional": "1000"}
	second := map[string]any{"symbol": "ETHUSDT", "side": "BUY", "positionSide": "LONG", "orderTime": 1000, "orderUpdateTime": 2000, "baseAsset": "ETH", "quoteAsset": "USDT", "executedQty": "2", "avgPrice": "1700", "notional": "3400"}
	insertEvent := func(body map[string]any) int64 {
		raw, _ := json.Marshal(body)
		res, e := s.DB().ExecContext(ctx, "INSERT INTO events(target,name,kind,body,stamp,historical) VALUES('kol','KOL','order',?,1000,0)", string(raw))
		if e != nil {
			t.Fatal(e)
		}
		id, _ := res.LastInsertId()
		if _, e = s.DB().ExecContext(ctx, "INSERT INTO outbox(event,channel) VALUES(?,'bark')", id); e != nil {
			t.Fatal(e)
		}
		return id
	}
	first := insertEvent(base)
	current := insertEvent(second)
	raw, _ := json.Marshal(second)
	combined, absorb, err := s.combineBatch(ctx, current, "kol", "bark", "order", string(raw), second)
	if err != nil {
		t.Fatal(err)
	}
	if len(absorb) != 1 || absorb[0] != first {
		t.Fatalf("absorbed %v", absorb)
	}
	var merged domain.LeaderFill
	if err = json.Unmarshal([]byte(combined), &merged); err != nil {
		t.Fatal(err)
	}
	if merged.Quantity.String() != "3" || merged.Notional.String() != "4400" {
		t.Fatalf("merged %+v", merged)
	}
	if price := compactNumber(merged.Price.String()); price != "1466.6666666667" && price != "1466.67" && !strings.HasPrefix(price, "1466.66") {
		t.Fatalf("merged price %s", price)
	}
}

func TestDeliverNextCombinesTradeAndCopyResult(t *testing.T) {
	ctx := context.Background()
	s, err := OpenService(ctx, filepath.Join(t.TempDir(), "notify-combined.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	stamp := time.Now().Add(-2 * time.Minute).UnixMilli()
	order := map[string]any{"symbol": "SKHYNIXUSDT", "side": "SELL", "positionSide": "LONG",
		"orderTime": stamp - 100, "orderUpdateTime": stamp, "executedQty": "2.43", "avgPrice": "971.18",
		"baseAsset": "SKHYNIX", "quoteAsset": "USDT", "notional": "2359.9674", "totalPnl": "36.0369"}
	key, err := RecordIdentity(order)
	if err != nil {
		t.Fatal(err)
	}
	leaderRaw, err := json.Marshal(order)
	if err != nil {
		t.Fatal(err)
	}
	resultRaw, err := json.Marshal(map[string]any{"copy_task_id": 1, "message": `SKHYNIXUSDT 平多，状态 FILLED
实际成交数量：1.19 SKHYNIX
实际成交均价：969.3 USDT
本笔平仓对应保证金（估算）：57.6734 USDT
本笔已实现盈亏（不含手续费）：16.9694 USDT`})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.DB().ExecContext(ctx, `INSERT OR REPLACE INTO settings(id,value) VALUES(1,'{"telegram_enabled":true,"telegram_token":"test","telegram_chat":"test"}')`); err != nil {
		t.Fatal(err)
	}
	if _, err = s.DB().ExecContext(ctx, `INSERT INTO copy_tasks(account_id,target_id,order_key,body,action,before_qty,lead_balance,client_id,state,created)
		VALUES(1,'kol',?,'{}','close','2','100','client','filled',?)`, key, stamp+100); err != nil {
		t.Fatal(err)
	}
	if _, err = s.DB().ExecContext(ctx, `INSERT INTO events(id,target,name,kind,body,stamp,historical) VALUES(1,'kol','KOL','order',?,?,0),(2,'kol','KOL','copy',?,?,0)`,
		string(leaderRaw), stamp, string(resultRaw), stamp+1000); err != nil {
		t.Fatal(err)
	}
	if _, err = s.DB().ExecContext(ctx, `INSERT INTO outbox(event,channel) VALUES(1,'telegram'),(2,'telegram')`); err != nil {
		t.Fatal(err)
	}
	var texts []string
	client := &http.Client{Transport: recoveryTransport(func(req *http.Request) (*http.Response, error) {
		var payload struct{ Text string }
		if err := json.NewDecoder(req.Body).Decode(&payload); err != nil {
			t.Fatal(err)
		}
		texts = append(texts, payload.Text)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
	})}
	for i := 0; i < 2; i++ {
		if worked, err := s.deliverNext(ctx, client); err != nil || !worked {
			t.Fatalf("delivery %d: worked=%t err=%v", i, worked, err)
		}
	}
	if len(texts) != 1 {
		t.Fatalf("sent %d messages, want 1", len(texts))
	}
	for _, fragment := range []string{"KOL · 交易与跟单", "SKHYNIXUSDT 平多", "【带单成交】", "数量：2.43 SKHYNIX · 均价：971.18 USDT", "【我的跟单】", "状态：已成交", "保证金（估算）：57.6734 USDT", "已实现盈亏（未扣手续费）：16.9694 USDT"} {
		if !strings.Contains(texts[0], fragment) {
			t.Errorf("missing %q in %s", fragment, texts[0])
		}
	}
	if got := countRows(t, s, "SELECT COUNT(*) FROM outbox WHERE status='sent'"); got != 2 {
		t.Fatalf("sent outbox rows = %d, want 2", got)
	}
}
