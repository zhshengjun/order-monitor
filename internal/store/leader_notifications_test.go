package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestLeaderNotificationSwitchIsIndependentOfListening(t *testing.T) {
	ctx := context.Background()
	s, err := OpenSQLiteStore(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.InitializeMonitorTables(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().ExecContext(ctx, `INSERT INTO targets(id,name) VALUES('123','one'),('456','two');
		INSERT INTO settings(id,value) VALUES(1,'{"telegram_enabled":true,"bark_enabled":true}');
		INSERT INTO events(id,target,name,kind,body,stamp,historical) VALUES
		(1,'123','one','order','{}',1,0),(2,'123','one','copy','{}',2,0),
		(3,'456','two','order','{}',3,0),(4,'123','one','order','{}',4,0),
		(5,'123','one','alert','{}',5,0)`); err != nil {
		t.Fatal(err)
	}
	enqueue := func(event int64) {
		t.Helper()
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err := QueueEventSeverity(ctx, tx, event, SeverityInfo); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	assertQueued := func(event int64, want int) {
		t.Helper()
		var got int
		err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox WHERE event=? AND status='pending'", event).Scan(&got)
		if err != nil || got != want {
			t.Fatalf("event %d has %d pending messages, want %d: %v", event, got, want, err)
		}
	}
	toggle := func(path string, enabled bool) {
		t.Helper()
		if err := s.ApplyControl(ctx, path, ControlInput{ID: "123", Enabled: &enabled}, time.Now()); err != nil {
			t.Fatal(err)
		}
	}

	enqueue(1)
	assertQueued(1, 2)
	toggle("/api/leader-notifications", false)
	assertQueued(1, 0)
	var enabled int
	if err := s.DB().QueryRowContext(ctx, "SELECT enabled FROM targets WHERE id='123'").Scan(&enabled); err != nil || enabled != 1 {
		t.Fatalf("muting changed listening: %d %v", enabled, err)
	}
	enqueue(2)
	enqueue(3)
	enqueue(5)
	assertQueued(2, 0)
	assertQueued(3, 2)
	assertQueued(5, 2)
	toggle("/api/leader-notifications", true)
	enqueue(4)
	assertQueued(1, 0)
	assertQueued(4, 2)
	toggle("/api/toggle", false)
	if err := s.DB().QueryRowContext(ctx, "SELECT notifications_enabled FROM targets WHERE id='123'").Scan(&enabled); err != nil || enabled != 1 {
		t.Fatalf("stopping listening changed notification preference: %d %v", enabled, err)
	}
}
