package exchange

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestExchangeClientsReportBusinessAndMalformedResponses(t *testing.T) {
	var notices []string
	ctx := WithResultReporter(context.Background(), func(route, reason string) {
		notices = append(notices, route+" "+reason)
	})
	httpClient := func(body string) *http.Client {
		return &http.Client{Transport: leaderTestTransport(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
	}
	leader, err := NewLeaderClient(httpClient(`{"code":"120125","message":"private message"}`), "https://example.com")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = leader.Detail(ctx, "123")
	futures, err := NewFuturesClient(httpClient(`{"code":-1021}`), "https://example.com", "key", "secret")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = futures.Positions(ctx)
	futures.client.Transport = httpClient(`{}`).Transport
	_, _ = futures.HedgeMode(ctx)
	futures.client.Transport = httpClient(`{"dualSidePosition":true}`).Transport
	_, _ = futures.HedgeMode(ctx)
	want := []string{"GET " + leaderAPI + "lead-portfolio/detail HTTP 200，Binance 业务码 120125",
		"GET /fapi/v3/positionRisk futures request failed: HTTP 200, Binance code -1021",
		"GET /fapi/v1/positionSide/dual missing futures position mode",
		"GET /fapi/v1/positionSide/dual "}
	if len(notices) != len(want) {
		t.Fatalf("notifications = %q", notices)
	}
	for i := range want {
		if notices[i] != want[i] {
			t.Errorf("notification %d = %q, want %q", i, notices[i], want[i])
		}
	}
}
