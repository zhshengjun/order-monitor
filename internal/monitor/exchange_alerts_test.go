package monitor

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestExchangeFailuresRequireThreeConsecutiveResults(t *testing.T) {
	ctx := context.Background()
	s, err := OpenService(ctx, filepath.Join(t.TempDir(), "exchange-alerts.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, err = s.DB().ExecContext(ctx, `INSERT OR REPLACE INTO settings(id,value) VALUES(1,'{"telegram_enabled":true,"bark_enabled":true}')`)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	failure := ExchangeFailure{Route: "POST /bapi/futures/v1/friendly/future/copy-trade/lead-portfolio/order-history", Reason: "HTTP 200，Binance 业务码 -1003"}
	failures := make(chan ExchangeFailure, 8)
	report := ExchangeAlertReporter(failures)
	report(failure.Route, failure.Reason)
	report(failure.Route, failure.Reason)
	report("GET /fapi/v1/ping", "网络错误")
	if got := len(failures); got != 0 {
		t.Fatalf("queued before third consecutive failure: %d", got)
	}
	report(failure.Route, "")
	report(failure.Route, failure.Reason)
	report(failure.Route, "返回结构异常")
	if got := len(failures); got != 0 {
		t.Fatalf("success did not reset the streak: %d", got)
	}
	report(failure.Route, failure.Reason)
	report(failure.Route, failure.Reason)
	if got := len(failures); got != 1 {
		t.Fatalf("queued %d notifications during outage, want 1", got)
	}
	if err = s.queueExchangeFailure(ctx, <-failures, now); err != nil {
		t.Fatal(err)
	}
	if got := countRows(t, s, "SELECT COUNT(*) FROM outbox"); got != 2 {
		t.Fatalf("outbox count = %d, want 2", got)
	}
	report(failure.Route, "")
	for i := 0; i < 3; i++ {
		report(failure.Route, failure.Reason)
	}
	if got := len(failures); got != 1 {
		t.Fatalf("queued %d notifications for a new outage, want 1", got)
	}
}
