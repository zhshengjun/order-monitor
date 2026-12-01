package exchange

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// FailureReporter receives only the route and a diagnostic safe to include in a notification.
type FailureReporter func(route, reason string)

type failureReporterKey struct{}

func WithFailureReporter(ctx context.Context, report FailureReporter) context.Context {
	return context.WithValue(ctx, failureReporterKey{}, report)
}

func ReportFailure(ctx context.Context, method, path string, err error) {
	if err == nil || errors.Is(ctx.Err(), context.Canceled) {
		return
	}
	report, ok := ctx.Value(failureReporterKey{}).(FailureReporter)
	if !ok {
		return
	}
	var futures ExchangeError
	var leader LeaderError
	var reason string
	switch {
	case errors.As(err, &futures):
		// During reconciliation Binance uses this response for a normal lookup miss.
		if method == "GET" && path == "/fapi/v1/order" && futures.Status == 400 && (futures.Code == -2013 || futures.Code == -2011) {
			return
		}
		reason = futures.Error()
	case errors.As(err, &leader):
		code := leader.Code
		if len(code) > 24 || strings.ContainsFunc(code, func(r rune) bool {
			return !(r >= '0' && r <= '9' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r == '-' || r == '_')
		}) {
			code = ""
		}
		reason = fmt.Sprintf("HTTP %d，Binance 业务码 %s", leader.Status, code)
	default:
		reason = err.Error()
	}
	path, _, _ = strings.Cut(path, "?")
	report(method+" "+path, reason)
}

// ReportLeaderFailure identifies the same route as the shared leader HTTP client.
func ReportLeaderFailure(ctx context.Context, method, path string, err error) {
	ReportFailure(ctx, method, leaderAPI+path, err)
}
