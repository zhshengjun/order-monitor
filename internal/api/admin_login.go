package api

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"order-monitor/internal/store"
)

const MinAdminTokenLength = 11

type adminLogin struct {
	db           *sql.DB
	initialToken string
}

type adminLoginState struct {
	nonce    []byte
	verifier []byte
}

func (a adminLogin) state(ctx context.Context) (adminLoginState, error) {
	var state adminLoginState
	err := a.db.QueryRowContext(ctx, "SELECT nonce,verifier FROM admin_login WHERE id=1").Scan(&state.nonce, &state.verifier)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return state, err
}

func (a adminLogin) digest(purpose string, nonce []byte, token string) []byte {
	mac := hmac.New(sha256.New, []byte(a.initialToken))
	mac.Write([]byte(purpose))
	mac.Write(nonce)
	mac.Write([]byte(token))
	return mac.Sum(nil)
}

func (a adminLogin) validToken(state adminLoginState, token string) bool {
	if state.nonce == nil {
		return hmac.Equal([]byte(token), []byte(a.initialToken))
	}
	return hmac.Equal(a.digest("order-monitor-login-v2", state.nonce, token), state.verifier)
}

func (a adminLogin) session(state adminLoginState) string {
	if state.nonce == nil {
		return hex.EncodeToString(a.digest("order-monitor-session-v1", nil, ""))
	}
	return hex.EncodeToString(a.digest("order-monitor-session-v2", state.nonce, ""))
}

func (a adminLogin) validSession(r *http.Request, state adminLoginState) bool {
	cookie, err := r.Cookie("om_session")
	return err == nil && hmac.Equal([]byte(cookie.Value), []byte(a.session(state)))
}

func (a adminLogin) authenticated(r *http.Request) bool {
	state, err := a.state(r.Context())
	return err == nil && a.validSession(r, state)
}

func (a adminLogin) rotate(r *http.Request, current, next string) error {
	if length := utf8.RuneCountInString(next); length < MinAdminTokenLength || length > 256 || next != strings.TrimSpace(next) {
		return store.InputError("新 Token 需为 11 至 256 个字符，且首尾不能有空白")
	}
	state, err := a.state(r.Context())
	if err != nil {
		return err
	}

	if !a.validSession(r, state) {
		return errLoginChanged
	}
	if !a.validToken(state, current) {
		time.Sleep(500 * time.Millisecond)
		return store.InputError("当前 Token 不正确")
	}
	if a.validToken(state, next) {
		return store.InputError("新 Token 必须与当前 Token 不同")
	}

	return a.replace(r.Context(), next, state.nonce, false)
}

const errLoginChanged = store.InputError("登录状态已变更，请重新登录")

// ResetAdminToken is the server-side recovery path for a forgotten token.
func ResetAdminToken(ctx context.Context, db *sql.DB, token string) error {
	login := adminLogin{db: db, initialToken: token}
	return login.replace(ctx, token, nil, true)
}

func (a adminLogin) replace(ctx context.Context, next string, expected []byte, force bool) error {
	nonce := make([]byte, 32)
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	result, err := a.db.ExecContext(ctx, `INSERT INTO admin_login(id,nonce,verifier) VALUES(1,?,?)
		ON CONFLICT(id) DO UPDATE SET nonce=excluded.nonce,verifier=excluded.verifier WHERE ? OR admin_login.nonce=?`,
		nonce, a.digest("order-monitor-login-v2", nonce, next), force, expected)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return errLoginChanged
	}
	return err
}
