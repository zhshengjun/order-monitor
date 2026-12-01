package monitor

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestExchangeFailuresQueueToEnabledChannelsAndDeduplicate(t *testing.T) {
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
	for _, elapsed := range []time.Duration{0, time.Minute, 16 * time.Minute} {
		if err = s.queueExchangeFailure(ctx, failure, now.Add(elapsed)); err != nil {
			t.Fatal(err)
		}
	}
	if got := countRows(t, s, "SELECT COUNT(*) FROM outbox"); got != 4 {
		t.Fatalf("outbox count = %d, want 4", got)
	}
	if got := countRows(t, s, "SELECT COUNT(*) FROM events WHERE kind='alert' AND json_extract(body,'$.reason')=?", failure.Reason); got != 2 {
		t.Fatalf("alert count = %d, want 2", got)
	}
}
