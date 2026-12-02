package monitor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"order-monitor/internal/exchange"
)

func TestHistoryRefreshPausesAllLeaderPollsUntilCompletion(t *testing.T) {
	ctx := context.Background()
	service, err := OpenService(ctx, filepath.Join(t.TempDir(), "monitor.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	if _, err := service.DB().ExecContext(ctx, "INSERT INTO targets(id,name,enabled) VALUES('123','A',1),('456','B',1)"); err != nil {
		t.Fatal(err)
	}
	requests := 0
	source, err := exchange.NewLeaderClient(&http.Client{Transport: recoveryTransport(func(*http.Request) (*http.Response, error) {
		requests++
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(
			`{"success":true,"code":"000000","data":{"list":[],"total":0}}`,
		))}, nil
	})}, "https://example.com")
	if err != nil {
		t.Fatal(err)
	}
	history := NewHistoryWorker(service, source)
	finish, err := history.beginPoll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	finishTransfer, err := history.beginPoll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := history.Refresh(ctx, "123"); err != nil {
		t.Fatal(err)
	}
	if err := history.page(ctx, "123"); err != nil || requests != 0 {
		t.Fatalf("history must wait for current poll: requests=%d error=%v", requests, err)
	}
	finish()
	if err := history.page(ctx, "123"); err != nil || requests != 0 {
		t.Fatalf("history must wait for the remaining poll: requests=%d error=%v", requests, err)
	}
	finishTransfer()

	for _, worker := range []string{"orders", "transfers"} {
		waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		_, err := history.beginPoll(waitCtx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s poll should wait during history: %v", worker, err)
		}
	}
	if err := history.Refresh(ctx, "456"); err != nil {
		t.Fatal(err)
	}

	if err := history.page(ctx, "123"); err != nil || requests != 1 || history.Active("123") {
		t.Fatalf("history should finish on empty page: requests=%d active=%t error=%v", requests, history.Active("123"), err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	_, err = history.beginPoll(waitCtx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("polling resumed before all refreshes ended: %v", err)
	}
	history.mu.Lock()
	history.finishRefresh("456")
	history.mu.Unlock()

	resumedCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	resumed, err := history.beginPoll(resumedCtx)
	if err != nil {
		t.Fatalf("leader poll did not resume: %v", err)
	}
	resumed()
}
