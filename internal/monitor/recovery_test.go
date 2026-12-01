package monitor

import (
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"order-monitor/internal/store"
)

type recoveryTransport func(*http.Request) (*http.Response, error)

func (f recoveryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestNotificationRecoveryClearsOldRetryWarning(t *testing.T) {
	ctx := context.Background()
	service, err := OpenService(ctx, filepath.Join(t.TempDir(), "notify-recovery.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	_, err = service.DB().ExecContext(ctx, `
		INSERT OR REPLACE INTO settings(id,value) VALUES(1,'{"telegram_enabled":true,"telegram_token":"test","telegram_chat":"test","bark_enabled":true}');
		INSERT INTO events(id,target,name,kind,body,stamp,historical) VALUES(1,'x','x','alert','{}',0,0),(2,'x','x','alert','{}',0,0);
		INSERT INTO outbox(event,channel,attempts,next_try,error) VALUES
		(1,'telegram',4,9999999999,'通知服务网络连接失败'),(2,'telegram',0,0,''),(1,'bark',4,9999999999,'通知服务网络连接失败');`)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: recoveryTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
	})}
	if worked, err := service.deliverNext(ctx, client); err != nil || !worked {
		t.Fatalf("delivery: worked=%t err=%v", worked, err)
	}
	if got := countRows(t, service, "SELECT COUNT(*) FROM outbox WHERE channel='telegram' AND status='pending' AND error='' AND next_try=0"); got != 1 {
		t.Fatalf("old Telegram item still has stale error or backoff")
	}
	if got := countRows(t, service, "SELECT COUNT(*) FROM outbox WHERE channel='bark' AND status='pending' AND error!=''"); got != 1 {
		t.Fatalf("other channel lost its own warning")
	}
}

func TestHealthRecoveryClearsActiveAlert(t *testing.T) {
	ctx := context.Background()
	service, err := OpenService(ctx, filepath.Join(t.TempDir(), "health-recovery.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	_, err = service.DB().ExecContext(ctx, `INSERT INTO futures_accounts VALUES(1,'broken','test-key','test-secret'),(2,'healthy','other-key','other-secret')`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.SaveAccountHealth(ctx, 1, false, false, false, "timeout"); err != nil {
		t.Fatal(err)
	}
	service.raise(ctx, store.AlertSpec{Key: "account-health:1", Title: "API Key 异常", Severity: store.SeverityWarning})
	canTrade := "false"
	calls := 0
	client := &http.Client{Transport: recoveryTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.URL.Path != "/fapi/v2/account" || req.Header.Get("X-MBX-APIKEY") != "test-key" {
			t.Error("recovery check should only check failed accounts")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"canTrade":` + canTrade + `}`))}, nil
	})}
	service.runHealth(ctx, client, true)
	if got := countRows(t, service, "SELECT COUNT(*) FROM alerts WHERE status='active'"); got != 1 {
		t.Fatalf("active alerts without trading permission = %d, want 1", got)
	}
	canTrade = "true"
	service.runHealth(ctx, client, true)
	if got := countRows(t, service, "SELECT COUNT(*) FROM alerts WHERE status='active'"); got != 0 {
		t.Fatalf("active alerts after recovery = %d, want 0", got)
	}
	if got := countRows(t, service, "SELECT COUNT(*) FROM account_health WHERE account_id=1 AND ok=1 AND failures=0"); got != 1 {
		t.Fatal("account health was not reset")
	}
	if calls != 2 {
		t.Fatalf("recovery check made %d requests, want 2", calls)
	}
}
