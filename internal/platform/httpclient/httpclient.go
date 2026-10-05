// Package httpclient builds the shared outbound HTTP client (the Feign equivalent):
// pooled transport, timeouts, request-id propagation and access logging.
package httpclient

import (
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/ntdat104/go-template/internal/config"
	"github.com/ntdat104/go-template/pkg/requestctx"
)

const HeaderRequestID = "X-Request-ID"

func New(cfg config.Client, log *slog.Logger) *http.Client {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: cfg.ConnectTimeout, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   20,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   cfg.ConnectTimeout,
		ExpectContinueTimeout: time.Second,
	}
	return &http.Client{
		Timeout:   cfg.Timeout,
		Transport: &loggingTransport{next: transport, log: log},
	}
}

type loggingTransport struct {
	next http.RoundTripper
	log  *slog.Logger
}

func (t *loggingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	if id := requestctx.RequestID(ctx); id != "" && req.Header.Get(HeaderRequestID) == "" {
		req = req.Clone(ctx)
		req.Header.Set(HeaderRequestID, id)
	}
	start := time.Now()
	resp, err := t.next.RoundTrip(req)
	attrs := []any{"method", req.Method, "url", req.URL.Redacted(), "duration_ms", time.Since(start).Milliseconds()}
	if err != nil {
		t.log.WarnContext(ctx, "outbound http failed", append(attrs, "error", err)...)
		return nil, err
	}
	t.log.DebugContext(ctx, "outbound http", append(attrs, "status", resp.StatusCode)...)
	return resp, nil
}
