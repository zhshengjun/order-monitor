package monitor

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestPositionLossReminderBackoff(t *testing.T) {
	ctx := context.Background()
	s, err := OpenService(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.InitializeMonitorTables(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = s.DB().ExecContext(ctx, "INSERT INTO futures_accounts(id,name,api_key,api_secret) VALUES(1,'test','',''); INSERT OR REPLACE INTO settings(id,value) VALUES(1,'{\"bark_enabled\":true}')")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1000, 0)
	position := riskPosition{Symbol: "BTCUSDT", Side: "BOTH", Amount: "1", InitialMargin: "100"}
	check := func(minute int, pnl string, want int) {
		t.Helper()
		position.UnrealizedPnL = pnl
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err := s.checkPositionLosses(ctx, tx, 1, "test", []riskPosition{position}, start.Add(time.Duration(minute)*time.Minute)); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		var got int
		err = s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox JOIN events ON events.id=outbox.event WHERE events.kind='position_loss' AND outbox.channel='bark'").Scan(&got)
		if err != nil || got != want {
			t.Fatalf("minute %d: got %d queued reminders, want %d; err=%v", minute, got, want, err)
		}
	}
	check(0, "-60", 0)
	check(1, "-61", 1)
	check(2, "-59", 1)
	check(3, "-61", 1)
	check(4, "-61", 2)
	check(9, "-61", 2)
	check(10, "-61", 3)
	check(13, "-60", 3)
	check(14, "-61", 4)
	position.Amount = "-1"
	check(15, "-61", 5)
}
