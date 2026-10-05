// Package logger builds the structured slog logger.
//
// Every record logged with a context (InfoContext, ErrorContext...) gets the request id
// automatically, like the MDC "%X{X-Request-ID}" pattern in logback.
// slog's JSON handler escapes \r \n, so log forging (CRLFLogConverter) is not possible.
package logger

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/ntdat104/go-template/pkg/requestctx"
)

func New(level, format, service, env string) *slog.Logger {
	return NewWithWriter(os.Stdout, level, format, service, env)
}

func NewWithWriter(w io.Writer, level, format, service, env string) *slog.Logger {
	opts := &slog.HandlerOptions{Level: parseLevel(level), AddSource: false}
	var h slog.Handler
	if strings.EqualFold(format, "text") {
		h = slog.NewTextHandler(w, opts)
	} else {
		h = slog.NewJSONHandler(w, opts)
	}
	return slog.New(contextHandler{h}).With("service", service, "env", env)
}

func parseLevel(s string) slog.Level {
	var l slog.Level
	if err := l.UnmarshalText([]byte(s)); err != nil {
		return slog.LevelInfo
	}
	return l
}

type contextHandler struct{ slog.Handler }

func (h contextHandler) Handle(ctx context.Context, r slog.Record) error {
	if id := requestctx.RequestID(ctx); id != "" {
		r.AddAttrs(slog.String("request_id", id))
	}
	return h.Handler.Handle(ctx, r)
}

func (h contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return contextHandler{h.Handler.WithAttrs(attrs)}
}

func (h contextHandler) WithGroup(name string) slog.Handler {
	return contextHandler{h.Handler.WithGroup(name)}
}
