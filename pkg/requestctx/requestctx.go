// Package requestctx stores request-scoped values (request id, language, actor) in context.Context.
// It is the Go equivalent of SLF4J MDC / Spring's LocaleContextHolder.
package requestctx

import (
	"context"

	"golang.org/x/text/language"
)

type ctxKey int

const (
	requestIDKey ctxKey = iota
	languageKey
	actorKey
)

func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey, id)
}

func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey).(string)
	return id
}

func WithLanguage(ctx context.Context, tag language.Tag) context.Context {
	return context.WithValue(ctx, languageKey, tag)
}

func Language(ctx context.Context, def language.Tag) language.Tag {
	if tag, ok := ctx.Value(languageKey).(language.Tag); ok {
		return tag
	}
	return def
}

func WithActor(ctx context.Context, actor string) context.Context {
	return context.WithValue(ctx, actorKey, actor)
}

// Actor returns the current auditor, or def when none is set (e.g. background jobs).
func Actor(ctx context.Context, def string) string {
	if a, ok := ctx.Value(actorKey).(string); ok && a != "" {
		return a
	}
	return def
}
