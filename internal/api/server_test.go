package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"order-monitor/internal/copy"
	"order-monitor/internal/exchange"
	"order-monitor/internal/monitor"
	"order-monitor/internal/store"
)

func TestDashboardRequiresLoginAndUsesOriginalContract(t *testing.T) {
	ctx := context.Background()
	core, err := store.OpenSQLiteStore(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer core.Close()
	if err := core.InitializeMonitorTables(ctx); err != nil {
		t.Fatal(err)
	}
	feature := monitor.New(copy.New(core))
	handler := Handler(core, feature, nil, nil, "test-admin-password", false, nil)
	get := func(cookie *http.Cookie) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "/api/state", nil)
		if cookie != nil {
			req.AddCookie(cookie)
		}
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		return out
	}
	if got := get(nil).Code; got != 401 {
		t.Fatalf("unauthenticated status %d", got)
	}
	metrics := httptest.NewRequest("GET", "/metrics", nil)
	metricsOut := httptest.NewRecorder()
	handler.ServeHTTP(metricsOut, metrics)
	if metricsOut.Code != 200 || !strings.Contains(metricsOut.Body.String(), "order_monitor_up 1") {
		t.Fatalf("metrics: %d %q", metricsOut.Code, metricsOut.Body.String())
	}
	login := httptest.NewRequest("POST", "/api/login", strings.NewReader(`{"token":"test-admin-password"}`))
	login.Header.Set("Content-Type", "application/json")
	out := httptest.NewRecorder()
	handler.ServeHTTP(out, login)
	if out.Code != 200 {
		t.Fatal(out.Body.String())
	}
	state := get(out.Result().Cookies()[0])
	if state.Code != 200 {
		t.Fatal(state.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(state.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"targets", "futures_accounts", "copy_bindings", "virtual_sessions", "virtual_positions", "copied_positions", "virtual_events", "copy_tasks", "copy_live", "unresolved_orders", "unresolved_manual_closes", "notification_errors"} {
		if _, ok := body[key].([]any); !ok {
			t.Errorf("missing array %s", key)
		}
	}
	settings := body["settings"].(map[string]any)
	for _, key := range []string{"telegram_token", "bark_key"} {
		if _, ok := settings[key]; ok {
			t.Errorf("secret included: %s", key)
		}
	}
}

func TestDeleteAccountConfirmsPositionsWithNumericID(t *testing.T) {
	ctx := context.Background()
	core, err := store.OpenSQLiteStore(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer core.Close()
	if err := core.InitializeMonitorTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := core.SaveAccount(ctx, store.AccountInput{Name: "test", Key: "key", Secret: "secret"}); err != nil {
		t.Fatal(err)
	}
	feature := monitor.New(copy.New(core))
	handler := Handler(core, feature, nil, nil, "test-admin-password", false, monitor.NewHistoryWorker(feature, nil))
	post := func(path, body string, cookie *http.Cookie) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if cookie != nil {
			req.AddCookie(cookie)
		}
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		return out
	}
	login := post("/api/login", `{"token":"test-admin-password"}`, nil)
	if login.Code != http.StatusOK {
		t.Fatal(login.Body.String())
	}
	cookie := login.Result().Cookies()[0]
	if _, err := core.DB().ExecContext(ctx, "INSERT INTO copied_positions VALUES(1,'kol','BTCUSDT','LONG','1')"); err != nil {
		t.Fatal(err)
	}
	out := post("/api/delete-account", `{"id":1}`, cookie)
	if out.Code != http.StatusConflict || !strings.Contains(out.Body.String(), "account_delete_confirmation_required") {
		t.Fatalf("delete without confirmation: %d %s", out.Code, out.Body.String())
	}
	out = post("/api/delete-account", `{"id":1,"confirm_positions":true}`, cookie)
	if out.Code != http.StatusOK {
		t.Fatalf("delete: %d %s", out.Code, out.Body.String())
	}
	var count int
	if err := core.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM futures_accounts").Scan(&count); err != nil || count != 0 {
		t.Fatalf("remaining accounts: %d, err: %v", count, err)
	}
}

func TestAccountLeadProfileSelectionAndClear(t *testing.T) {
	ctx := context.Background()
	core, err := store.OpenSQLiteStore(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer core.Close()
	if err := core.InitializeMonitorTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := core.SaveAccount(ctx, store.AccountInput{Name: "test", Key: "key", Secret: "secret"}); err != nil {
		t.Fatal(err)
	}
	const portfolio = "1234567890123456789"
	const avatar = "https://example.com/avatar.png"
	detailCalls := 0
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		detailCalls++
		if !strings.HasSuffix(r.URL.Path, "/lead-portfolio/detail") || r.URL.Query().Get("portfolioId") != portfolio {
			t.Errorf("unexpected detail request: %s", r.URL)
		}
		fmt.Fprintf(w, `{"success":true,"code":"000000","data":{"leadPortfolioId":%q,"marginBalance":"50","avatarUrl":%q,"currentCopyCount":0,"maxCopyCount":200,"copyAum":"1234.5600"}}`, portfolio, avatar)
	}))
	defer upstream.Close()
	leader, err := exchange.NewLeaderClient(upstream.Client(), upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	feature := monitor.New(copy.New(core))
	handler := Handler(core, feature, leader, nil, "test-admin-password", false, nil)
	request := func(method, path, body string, cookie *http.Cookie) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if cookie != nil {
			req.AddCookie(cookie)
		}
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		return out
	}
	login := request(http.MethodPost, "/api/login", `{"token":"test-admin-password"}`, nil)
	if login.Code != http.StatusOK {
		t.Fatal(login.Body.String())
	}
	cookie := login.Result().Cookies()[0]
	assertProfile := func(wantID, wantAvatar string) {
		t.Helper()
		out := request(http.MethodGet, "/api/state", "", cookie)
		var data struct {
			Accounts []struct {
				Portfolio string  `json:"lead_portfolio_id"`
				Avatar    string  `json:"lead_avatar_url"`
				Count     *int64  `json:"lead_copy_count"`
				Limit     *int64  `json:"lead_copy_limit"`
				CopyAUM   *string `json:"lead_copy_aum"`
			} `json:"futures_accounts"`
		}
		if err := json.Unmarshal(out.Body.Bytes(), &data); err != nil || len(data.Accounts) != 1 {
			t.Fatalf("dashboard: %d %v", out.Code, err)
		}
		actual := data.Accounts[0]
		if actual.Portfolio != wantID || actual.Avatar != wantAvatar {
			t.Fatalf("profile = %+v, want %q %q", actual, wantID, wantAvatar)
		}
		if wantID != "" {
			if actual.Count == nil || *actual.Count != 0 || actual.Limit == nil || *actual.Limit != 200 || actual.CopyAUM == nil || *actual.CopyAUM != "1234.5600" {
				t.Fatalf("unexpected Binance copy stats: %+v", actual)
			}
		} else if actual.Count != nil || actual.Limit != nil || actual.CopyAUM != nil {
			t.Fatalf("unexpected stats without lead profile: %+v", actual)
		}
	}
	assertProfile("", "")
	for _, tc := range []struct{ body, id, avatar string }{
		{`{"account_id":1,"name":"test","lead_portfolio_id":"` + portfolio + `","lead_avatar_url":"https://untrusted.example/"}`, portfolio, avatar},
		{`{"account_id":1,"name":"renamed"}`, portfolio, avatar},
		{`{"account_id":1,"name":"renamed","lead_portfolio_id":""}`, "", ""},
	} {
		out := request(http.MethodPost, "/api/futures-account", tc.body, cookie)
		if out.Code != http.StatusOK {
			t.Fatalf("save: %d %s", out.Code, out.Body.String())
		}
		assertProfile(tc.id, tc.avatar)
	}
	if detailCalls != 1 {
		t.Fatalf("detail calls = %d, want 1", detailCalls)
	}
}
