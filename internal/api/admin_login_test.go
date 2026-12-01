package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"order-monitor/internal/copy"
	"order-monitor/internal/monitor"
	"order-monitor/internal/store"
)

func TestAdminTokenRotationAndRecovery(t *testing.T) {
	ctx := context.Background()
	db, err := store.OpenSQLiteStore(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitializeMonitorTables(ctx); err != nil {
		t.Fatal(err)
	}
	const initial = "original-test-token"
	const rotated = "abcdefghijk"
	const recovery = "一二三四五六七八九十甲"
	handler := func(token string) http.Handler {
		return Handler(db, monitor.New(copy.New(db)), nil, nil, token, false, nil)
	}
	h := handler(initial)
	request := func(method, path string, body map[string]string, cookie *http.Cookie, want int) *httptest.ResponseRecorder {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(method, path, strings.NewReader(string(raw)))
		r.Header.Set("Content-Type", "application/json")
		if cookie != nil {
			r.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: got %d, want %d", method, path, w.Code, want)
		}
		return w
	}
	login := func(token string, want int) *httptest.ResponseRecorder {
		return request(http.MethodPost, "/api/login", map[string]string{"token": token}, nil, want)
	}
	update := map[string]string{"current_token": initial, "new_token": rotated}
	request(http.MethodPost, "/api/login-token", update, nil, http.StatusUnauthorized)
	oldCookie := login(initial, http.StatusOK).Result().Cookies()[0]
	bad := map[string]string{"current_token": "wrong", "new_token": rotated}
	request(http.MethodPost, "/api/login-token", bad, oldCookie, http.StatusBadRequest)
	bad = map[string]string{"current_token": initial, "new_token": "1234567890"}
	request(http.MethodPost, "/api/login-token", bad, oldCookie, http.StatusBadRequest)
	bad["new_token"] = "一二三四五六七八九十"
	request(http.MethodPost, "/api/login-token", bad, oldCookie, http.StatusBadRequest)
	result := request(http.MethodPost, "/api/login-token", update, oldCookie, http.StatusOK)
	if cookies := result.Result().Cookies(); len(cookies) != 1 || cookies[0].MaxAge >= 0 {
		t.Fatal("rotation must clear the session cookie")
	}

	h = handler(initial)
	request(http.MethodGet, "/api/state", nil, oldCookie, http.StatusUnauthorized)
	login(initial, http.StatusUnauthorized)
	newCookie := login(rotated, http.StatusOK).Result().Cookies()[0]
	request(http.MethodGet, "/api/state", nil, newCookie, http.StatusOK)

	if err := ResetAdminToken(ctx, db.DB(), recovery); err != nil {
		t.Fatal(err)
	}
	h = handler(recovery)
	request(http.MethodGet, "/api/state", nil, oldCookie, http.StatusUnauthorized)
	request(http.MethodGet, "/api/state", nil, newCookie, http.StatusUnauthorized)
	login(rotated, http.StatusUnauthorized)
	login(recovery, http.StatusOK)
}
