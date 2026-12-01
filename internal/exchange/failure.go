package exchange

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ResultReporter receives one outcome per actual request. An empty reason means success.
type ResultReporter func(route, reason string)

type resultReporterKey struct{}

func WithResultReporter(ctx context.Context, report ResultReporter) context.Context {
	return context.WithValue(ctx, resultReporterKey{}, report)
}

func reportResult(ctx context.Context, method, path string, err error, checks []func() error) {
	if errors.Is(ctx.Err(), context.Canceled) {
		return
	}
	report, ok := ctx.Value(resultReporterKey{}).(ResultReporter)
	if !ok {
		return
	}
	for _, check := range checks {
		if err != nil {
			break
		}
		err = check()
	}
	var futures ExchangeError
	var leader LeaderError
	var reason string
	switch {
	case err == nil:
	case errors.As(err, &futures):
		// During reconciliation Binance uses this response for a normal lookup miss.
		if method == "GET" && path == "/fapi/v1/order" && futures.Status == 400 && (futures.Code == -2013 || futures.Code == -2011) {
			break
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
