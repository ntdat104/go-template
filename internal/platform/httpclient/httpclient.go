package httpclient

import (
	"net"
	"net/http"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/internal/config"
	"github.com/ntdat104/go-template/pkg/requestctx"
)

const HeaderRequestID = "X-Request-ID"

func New(cfg config.Client, log *logrus.Entry) *http.Client {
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
	log  *logrus.Entry
}

func (t *loggingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	if id := requestctx.RequestID(ctx); id != "" && req.Header.Get(HeaderRequestID) == "" {
		req = req.Clone(ctx)
		req.Header.Set(HeaderRequestID, id)
	}
	start := time.Now()
	resp, err := t.next.RoundTrip(req)
	entry := t.log.WithContext(ctx).WithFields(logrus.Fields{
		"method": req.Method, "url": req.URL.Redacted(), "duration_ms": time.Since(start).Milliseconds(),
	})
	if err != nil {
		entry.WithError(err).Warn("outbound http failed")
		return nil, err
	}
	entry.WithField("status", resp.StatusCode).Debug("outbound http")
	return resp, nil
}
