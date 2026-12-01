package api

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"order-monitor/internal/copy"
	"order-monitor/internal/exchange"
	"order-monitor/internal/monitor"
	"order-monitor/internal/store"
	"order-monitor/internal/web"
)

func Handler(core *store.SQLiteStore, service *monitor.Service, leader *exchange.LeaderClient, leaderErr error, token string, secure bool, history *monitor.HistoryWorker) http.Handler {
	login := adminLogin{db: core.DB(), initialToken: token}
	mux := http.NewServeMux()
	reply := func(w http.ResponseWriter, status int, data any) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(data)
	}
	fail := func(w http.ResponseWriter, status int, message string) {
		reply(w, status, map[string]string{"error": message})
	}
	auth := login.authenticated
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { reply(w, 200, map[string]bool{"ok": true}) })
	for path, file := range map[string]string{"/{$}": "index.html", "/app.js": "app.js", "/style.css": "style.css"} {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
			data, err := web.Assets.ReadFile("static/" + file)
			if err != nil {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", mime.TypeByExtension(filepath.Ext(file)))
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' https:; style-src 'self'; script-src 'self'; frame-ancestors 'none'; base-uri 'none'")
			w.Write(data)
		})
	}
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		text, err := service.Metrics(r.Context())
		if err != nil {
			http.Error(w, "metrics unavailable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte(text))
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		if !auth(r) {
			fail(w, 401, "请先登录")
			return
		}
		state, err := service.Dashboard(r.Context())
		if err != nil {
			fail(w, 500, "服务器处理失败")
			return
		}
		reply(w, 200, state)
	})
	mux.HandleFunc("GET /api/search", func(w http.ResponseWriter, r *http.Request) {
		if !auth(r) {
			fail(w, 401, "请先登录")
			return
		}
		if leaderErr != nil {
			fail(w, 500, "带单员接口配置无效")
			return
		}
		page := 1
		if raw := r.URL.Query().Get("page"); raw != "" {
			var err error
			page, err = strconv.Atoi(raw)
			if err != nil {
				fail(w, 400, "页码无效")
				return
			}
		}
		result, err := leader.Search(r.Context(), strings.TrimSpace(r.URL.Query().Get("q")), page)
		if err != nil {
			fail(w, 400, err.Error())
			return
		}
		reply(w, 200, result)
	})
	mux.HandleFunc("GET /api/leader-positions", func(w http.ResponseWriter, r *http.Request) {
		if !auth(r) {
			fail(w, 401, "请先登录")
			return
		}
		result, err := service.LeaderPositions(r.Context(), r.URL.Query().Get("target"), history != nil && history.Active(r.URL.Query().Get("target")))
		if err != nil {
			var invalid exchange.InputError
			if errors.As(err, &invalid) {
				fail(w, 400, invalid.Error())
			} else {
				fail(w, 500, "服务器处理失败")
			}
			return
		}
		reply(w, 200, result)
	})
	mux.HandleFunc("GET /api/futures-snapshot", func(w http.ResponseWriter, r *http.Request) {
		if !auth(r) {
			fail(w, 401, "请先登录")
			return
		}
		id, err := strconv.ParseInt(r.URL.Query().Get("account_id"), 10, 64)
		if err != nil {
			fail(w, 400, "账号参数错误")
			return
		}
		data, err := service.Snapshot(r.Context(), id, &http.Client{Timeout: exchange.FuturesRequestTimeout})
		if err != nil {
			var invalid exchange.InputError
			if errors.As(err, &invalid) {
				fail(w, 400, invalid.Error())
			} else {
				fail(w, 400, "账户查询失败")
			}
			return
		}
		reply(w, 200, data)
	})
	mux.HandleFunc("GET /api/leader-mark-prices", func(w http.ResponseWriter, r *http.Request) {
		if !auth(r) {
			fail(w, 401, "请先登录")
			return
		}
		data, _ := exchange.MarkPrices(r.Context(), &http.Client{Timeout: exchange.FuturesRequestTimeout})
		reply(w, 200, data)
	})
	mux.HandleFunc("GET /api/futures-network", func(w http.ResponseWriter, r *http.Request) {
		if !auth(r) {
			fail(w, 401, "请先登录")
			return
		}
		reply(w, 200, exchange.FuturesNetwork(r.Context(), &http.Client{Timeout: exchange.FuturesRequestTimeout}))
	})
	mux.HandleFunc("GET /api/events", func(w http.ResponseWriter, r *http.Request) {
		if !auth(r) {
			fail(w, 401, "请先登录")
			return
		}
		q := r.URL.Query()
		page, limit := 1, 50
		var err error
		if q.Has("page") {
			page, err = strconv.Atoi(q.Get("page"))
			if err != nil {
				fail(w, 400, "页码无效")
				return
			}
		}
		if q.Has("limit") {
			limit, err = strconv.Atoi(q.Get("limit"))
			if err != nil {
				fail(w, 400, "每页数量无效")
				return
			}
		}
		kind, action := q.Get("kind"), q.Get("action")
		if action != "" && (kind != "order" || (action != "open" && action != "close")) {
			fail(w, 400, "开平仓筛选参数无效")
			return
		}
		result, err := service.Events(r.Context(), q.Get("target"), kind, action, page, limit)
		if err != nil {
			fail(w, 500, "服务器处理失败")
			return
		}
		reply(w, 200, result)
	})
	mux.HandleFunc("GET /api/copy-task-pnl", func(w http.ResponseWriter, r *http.Request) {
		if !auth(r) {
			fail(w, 401, "请先登录")
			return
		}
		q := r.URL.Query()
		account, err := strconv.ParseInt(q.Get("account_id"), 10, 64)
		if err != nil {
			fail(w, 400, "账号参数错误")
			return
		}
		task, err := strconv.ParseInt(q.Get("task_id"), 10, 64)
		if err != nil {
			fail(w, 400, "跟单记录参数错误")
			return
		}
		result, err := service.CopyPnL(r.Context(), account, task, &http.Client{Timeout: exchange.FuturesRequestTimeout})
		if err != nil {
			var invalid exchange.InputError
			if errors.As(err, &invalid) {
				fail(w, 400, invalid.Error())
			} else {
				fail(w, 500, "服务器处理失败")
			}
			return
		}
		reply(w, 200, result)
	})
	mux.HandleFunc("GET /api/copy-tasks", func(w http.ResponseWriter, r *http.Request) {
		if !auth(r) {
			fail(w, 401, "请先登录")
			return
		}
		q := r.URL.Query()
		account, err := strconv.ParseInt(q.Get("account_id"), 10, 64)
		if err != nil {
			fail(w, 400, "账号参数错误")
			return
		}
		page, limit := 1, 50
		if q.Has("page") {
			page, err = strconv.Atoi(q.Get("page"))
			if err != nil {
				fail(w, 400, "页码无效")
				return
			}
		}
		if q.Has("limit") {
			limit, err = strconv.Atoi(q.Get("limit"))
			if err != nil {
				fail(w, 400, "每页数量无效")
				return
			}
		}
		result, err := service.CopyRecords(r.Context(), account, page, limit)
		if err != nil {
			var invalid exchange.InputError
			if errors.As(err, &invalid) {
				fail(w, 400, invalid.Error())
			} else {
				fail(w, 500, "服务器处理失败")
			}
			return
		}
		reply(w, 200, result)
	})
	for _, path := range []string{"/api/login", "/api/logout", "/api/login-token", "/api/toggle", "/api/leader-notifications", "/api/copy-binding", "/api/copy-multiplier", "/api/copy-live", "/api/virtual-session", "/api/targets", "/api/display-order", "/api/futures-account", "/api/settings", "/api/leader-history-refresh", "/api/delete-target", "/api/delete-account", "/api/test-notification", "/api/resolve-copy-task", "/api/copy-position", "/api/risk-breaker"} {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			if origin := r.Header.Get("Origin"); origin != "" {
				u, err := url.Parse(origin)
				if err != nil || u.Host != r.Host {
					fail(w, 403, "跨站请求已拒绝")
					return
				}
			}
			contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || contentType != "application/json" {
				fail(w, 415, "需要 application/json")
				return
			}
			raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16384))
			var body map[string]any
			if err != nil || json.Unmarshal(raw, &body) != nil || body == nil {
				fail(w, 400, "请求体必须为对象")
				return
			}
			cookie := &http.Cookie{Name: "om_session", Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: secure}
			if path == "/api/login" {
				input, _ := body["token"].(string)
				state, err := login.state(r.Context())
				if err != nil {
					fail(w, 500, "登录暂不可用")
					return
				}
				if !login.validToken(state, input) {
					time.Sleep(500 * time.Millisecond)
					fail(w, 401, "访问口令错误")
					return
				}
				cookie.Value = login.session(state)
			} else {
				if !auth(r) {
					fail(w, 401, "请先登录")
					return
				}
				if path != "/api/logout" {
					var operationErr error
					switch path {
					case "/api/login-token":
						current, _ := body["current_token"].(string)
						next, _ := body["new_token"].(string)
						if err := login.rotate(r, current, next); err != nil {
							var invalid store.InputError
							if errors.As(err, &invalid) {
								fail(w, 400, invalid.Error())
							} else {
								fail(w, 500, "登录 Token 保存失败")
							}
							return
						}
						cookie.MaxAge = -1
						http.SetCookie(w, cookie)
						reply(w, 200, map[string]bool{"ok": true})
						return
					case "/api/resolve-copy-task":
						var request struct {
							ID int64 `json:"id"`
						}
						if json.Unmarshal(raw, &request) != nil || request.ID <= 0 {
							fail(w, 400, "跟单记录参数错误")
							return
						}
						result, err := service.ResolveSubmittedCopy(r.Context(), request.ID, copy.ClientFactory(&http.Client{Timeout: exchange.FuturesRequestTimeout}))
						if err != nil {
							var invalid store.InputError
							if errors.As(err, &invalid) {
								fail(w, 400, invalid.Error())
							} else {
								fail(w, 500, "订单核对失败")
							}
							return
						}
						reply(w, 200, map[string]any{"ok": true, "result": result})
						return
					case "/api/copy-position":
						var request copy.PositionAdjustment
						if json.Unmarshal(raw, &request) != nil {
							fail(w, 400, "持仓修正参数错误")
							return
						}
						if err := service.AdjustCopyPosition(r.Context(), request); err != nil {
							var invalid store.InputError
							if errors.As(err, &invalid) {
								fail(w, 400, invalid.Error())
							} else {
								fail(w, 500, "服务器处理失败")
							}
							return
						}
						reply(w, 200, map[string]bool{"ok": true})
						return
					case "/api/risk-breaker":
						var request struct {
							Scope  string `json:"scope"`
							Action string `json:"action"`
						}
						if json.Unmarshal(raw, &request) != nil || request.Action != "reset" {
							fail(w, 400, "风控操作参数错误")
							return
						}
						if err := service.ResetBreaker(r.Context(), request.Scope); err != nil {
							var invalid store.InputError
							if errors.As(err, &invalid) {
								fail(w, 400, invalid.Error())
							} else {
								fail(w, 500, "服务器处理失败")
							}
							return
						}
						reply(w, 200, map[string]bool{"ok": true})
						return
					case "/api/test-notification":
						operationErr = service.TestNotification(r.Context(), &http.Client{Timeout: 15 * time.Second}, body)
					case "/api/delete-target", "/api/delete-account":
						if history == nil {
							fail(w, 500, "后台服务不可用")
							return
						}
						isTarget := path == "/api/delete-target"
						var request struct {
							ID               json.RawMessage `json:"id"`
							ConfirmPositions bool            `json:"confirm_positions"`
						}
						if json.Unmarshal(raw, &request) != nil {
							fail(w, 400, "参数错误")
							return
						}
						var id any
						if isTarget {
							var value string
							if json.Unmarshal(request.ID, &value) != nil {
								fail(w, 400, "带单员参数错误")
								return
							}
							id = value
						} else {
							var value int64
							if json.Unmarshal(request.ID, &value) != nil {
								fail(w, 400, "账号参数错误")
								return
							}
							id = value
						}
						operationErr = history.Delete(r.Context(), isTarget, id, request.ConfirmPositions, &http.Client{Timeout: 15 * time.Second})
						if errors.Is(operationErr, monitor.ErrAccountDeleteConfirmation) {
							reply(w, http.StatusConflict, map[string]string{
								"error": operationErr.Error(),
								"code":  "account_delete_confirmation_required",
							})
							return
						}
					case "/api/leader-history-refresh":
						var req struct {
							Target string `json:"target"`
						}
						if json.Unmarshal(raw, &req) != nil || history == nil {
							fail(w, 400, "参数错误")
							return
						}
						operationErr = history.Refresh(r.Context(), req.Target)
					case "/api/settings":
						operationErr = service.SaveSettings(r.Context(), body)
					case "/api/futures-account":
						var account store.AccountInput
						if json.Unmarshal(raw, &account) != nil {
							fail(w, 400, "账号参数错误")
							return
						}
						if account.LeadPortfolioID != nil {
							portfolio := strings.TrimSpace(*account.LeadPortfolioID)
							if portfolio != "" {
								if !store.ValidLeadPortfolioID(portfolio) {
									fail(w, 400, "带单组合 ID 必须为 1～30 位数字")
									return
								}
								if leaderErr != nil || leader == nil {
									fail(w, 502, "带单员接口不可用")
									return
								}
								detail, err := leader.Detail(r.Context(), portfolio)
								if err != nil {
									fail(w, 502, "查询带单组合失败："+err.Error())
									return
								}
								account.LeadAvatarURL = detail.AvatarURL
							}
						}
						operationErr = service.SaveAccountChecked(r.Context(), &http.Client{Timeout: exchange.FuturesRequestTimeout}, account)
					case "/api/targets":
						if leaderErr != nil {
							fail(w, 500, "带单员接口配置无效")
							return
						}
						var target struct {
							ID string `json:"id"`
						}
						if json.Unmarshal(raw, &target) != nil {
							fail(w, 400, "带单员参数错误")
							return
						}
						operationErr = service.AddTarget(r.Context(), leader, target.ID, time.Now())
					case "/api/display-order":
						var order struct {
							Kind     string
							ID       string
							Relative string `json:"relative_id"`
							Side     string
						}
						if json.Unmarshal(raw, &order) != nil {
							fail(w, 400, "排序参数无效")
							return
						}
						operationErr = service.Reorder(r.Context(), order.Kind, order.ID, order.Relative, order.Side)
					default:
						var input store.ControlInput
						if err := json.Unmarshal(raw, &input); err != nil {
							fail(w, 400, "参数错误")
							return
						}
						operationErr = service.ApplyControl(r.Context(), path, input, time.Now())
					}
					if err := operationErr; err != nil {
						var invalid exchange.InputError
						if errors.As(err, &invalid) {
							fail(w, 400, invalid.Error())
						} else {
							fail(w, 500, "服务器处理失败")
						}
						return
					}
					reply(w, 200, map[string]bool{"ok": true})
					return
				}
				cookie.MaxAge = -1
			}
			http.SetCookie(w, cookie)
			reply(w, 200, map[string]bool{"ok": true})
		})
	}
	return mux
}
