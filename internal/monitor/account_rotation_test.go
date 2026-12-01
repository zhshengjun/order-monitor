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

type rotationTransport func(*http.Request) (*http.Response, error)

func (f rotationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestSaveAccountCheckedKeepsAttributionOnlyForVerifiedRotation(t *testing.T) {
	ctx := context.Background()
	s, err := OpenService(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.InitializeMonitorTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveAccount(ctx, store.AccountInput{Name: "test", Key: "old", Secret: "old-secret"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().ExecContext(ctx, "INSERT INTO copied_positions VALUES(1,'kol','BTCUSDT','LONG','1')"); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: rotationTransport(func(req *http.Request) (*http.Response, error) {
		var body string
		switch req.URL.Path {
		case "/fapi/v2/account":
			body = `{"canTrade":true}`
		case "/fapi/v3/balance":
			body = `[{"accountAlias":"same-account"}]`
			if req.Header.Get("X-MBX-APIKEY") == "other" {
				body = `[{"accountAlias":"different-account"}]`
			}
		default:
			t.Fatalf("unexpected request %s", req.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
	})}
	id := int64(1)
	update := store.AccountInput{ID: &id, Name: "test", Key: "other", Secret: "new-secret"}
	if err := s.SaveAccountChecked(ctx, client, update); err == nil {
		t.Fatal("expected a different account to be rejected while attribution exists")
	}
	update.Key = "new"
	if err := s.SaveAccountChecked(ctx, client, update); err != nil {
		t.Fatal(err)
	}
	var key, quantity string
	err = s.DB().QueryRowContext(ctx, "SELECT api_key,quantity FROM futures_accounts JOIN copied_positions ON account_id=id").Scan(&key, &quantity)
	if err != nil || key != "new" || quantity != "1" {
		t.Fatalf("rotation did not save the key and preserve the position: err=%v", err)
	}
	if _, err := s.DB().ExecContext(ctx, "DELETE FROM copied_positions WHERE account_id=1"); err != nil {
		t.Fatal(err)
	}
	update.Key = "other"
	if err := s.SaveAccountChecked(ctx, client, update); err != nil {
		t.Fatalf("expected a clean account to support rebinding: %v", err)
	}
}
