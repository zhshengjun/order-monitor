package exchange

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type leaderTestTransport func(*http.Request) (*http.Response, error)

func (f leaderTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestLeaderBusinessErrorControlsSharedCooldown(t *testing.T) {
	for _, tc := range []struct {
		name, body, code string
		cooldown         bool
	}{
		{"history limit without message", `{"code":"11012005"}`, "11012005", true},
		{"numeric limit", `{"code":-1003,"msg":"Too many requests"}`, "-1003", true},
		{"web business code", `{"code":"120125","message":"请求过于频繁"}`, "120125", true},
		{"invalid listen key", `{"code":-1125,"msg":"Invalid listen key"}`, "-1125", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := 0
			client, err := NewLeaderClient(&http.Client{Transport: leaderTestTransport(func(*http.Request) (*http.Response, error) {
				requests++
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Retry-After": {"15"}}, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})}, "https://example.com")
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			_, err = client.History(ctx, "live", 1, 20)
			var apiErr LeaderError
			if !errors.As(err, &apiErr) || apiErr.Code != tc.code || (tc.code != "11012005" && apiErr.Message == "") {
				t.Fatalf("unexpected API error: %v", err)
			}
			left := time.Until(client.budget.cooldown)
			if tc.cooldown {
				if left < 14*time.Second || left > 15*time.Second {
					t.Fatalf("did not honor Retry-After: %s", left)
				}
				_, err = client.BackfillHistory(ctx, "other", 1, 100)
				if !errors.Is(err, ErrLeaderBudgetBusy) || requests != 1 {
					t.Fatalf("backfill bypassed shared cooldown: requests=%d error=%v", requests, err)
				}
			} else if left > 0 {
				t.Fatalf("unexpected cooldown: %s", left)
			}
		})
	}
}

func TestLeaderBackfillYieldsToLiveWaiter(t *testing.T) {
	budget := leaderRequestBudget{liveWaiting: 1}
	ctx := context.Background()
	if err := budget.acquire(ctx, backfillLeaderRequest); !errors.Is(err, ErrLeaderBudgetBusy) {
		t.Fatalf("backfill should yield: %v", err)
	}
	if err := budget.acquire(ctx, liveLeaderRequest); err != nil {
		t.Fatal(err)
	}
}

func TestLeaderBackfillSpacingDoesNotBlockLivePolling(t *testing.T) {
	var budget leaderRequestBudget
	ctx := context.Background()
	if err := budget.acquire(ctx, backfillLeaderRequest); err != nil {
		t.Fatal(err)
	}
	if spacing := budget.backfillNext.Sub(budget.next) + leaderRequestSpacing; spacing != 5*time.Second {
		t.Fatalf("unexpected backfill spacing: %s", spacing)
	}
	budget.next = time.Time{} // Shared request spacing has elapsed.
	if err := budget.acquire(ctx, backfillLeaderRequest); !errors.Is(err, ErrLeaderBudgetBusy) {
		t.Fatalf("backfill should wait: %v", err)
	}
	if err := budget.acquire(ctx, liveLeaderRequest); err != nil {
		t.Fatal(err)
	}
	budget.next = time.Time{}
	budget.backfillNext = time.Time{}
	if err := budget.acquire(ctx, backfillLeaderRequest); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryBackfillLimitCooldown(t *testing.T) {
	for _, tc := range []struct {
		priority   leaderRequestPriority
		retryAfter string
		want       time.Duration
	}{
		{backfillLeaderRequest, "", 3 * time.Second},
		{backfillLeaderRequest, "45", 45 * time.Second},
		{liveLeaderRequest, "", time.Minute},
	} {
		var budget leaderRequestBudget
		started := time.Now()
		budget.observe(tc.priority, http.StatusOK, tc.retryAfter, "11012005", "")
		if elapsed := budget.cooldown.Sub(started); elapsed < tc.want || elapsed > tc.want+time.Second {
			t.Errorf("priority=%d Retry-After=%q: cooldown %s, want %s", tc.priority, tc.retryAfter, elapsed, tc.want)
		}
	}
}

func TestLiveOrderSpacingSharedAcrossPolls(t *testing.T) {
	var budget leaderRequestBudget
	ctx := context.Background()
	if err := budget.acquire(ctx, liveLeaderRequest); err != nil {
		t.Fatal(err)
	}
	if spacing := budget.liveNext.Sub(budget.next) + leaderRequestSpacing; spacing != 2*time.Second {
		t.Fatalf("unexpected live order spacing: %s", spacing)
	}
	budget.next = time.Time{}
	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if err := budget.acquire(waitCtx, liveLeaderRequest); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("next live poll must wait for the shared interval: %v", err)
	}
	budget.liveWaiting = 1
	normalCtx, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	if err := budget.acquire(normalCtx, normalLeaderRequest); err != nil {
		t.Fatalf("normal request should fit between live polls: %v", err)
	}
}
