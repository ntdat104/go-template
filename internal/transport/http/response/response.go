// Package response writes the standard JSON envelope {meta, data} and maps errors to it.
package response

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/i18n"
	"github.com/ntdat104/go-template/pkg/requestctx"
	"github.com/ntdat104/go-template/pkg/semaphore"
	"github.com/ntdat104/go-template/pkg/timeutil"
)

type Meta struct {
	ServiceCode string      `json:"serviceCode"`
	RequestID   string      `json:"requestId,omitempty"`
	Timestamp   int64       `json:"timestamp"`
	Datetime    string      `json:"datetime"`
	Code        apperr.Code `json:"code"`
	Message     string      `json:"message"`
	Total       *int64      `json:"total,omitempty"`
	Errors      []Violation `json:"errors,omitempty"`
}

type Violation struct {
	Field         string      `json:"field"`
	RejectedValue any         `json:"rejectedValue,omitempty"`
	Code          apperr.Code `json:"code"`
	Message       string      `json:"message"`
}

type Body struct {
	Meta Meta `json:"meta"`
	Data any  `json:"data,omitempty"`
}

// Writer renders envelopes. It is created once and shared by all handlers.
type Writer struct {
	ServiceCode string
	Log         *slog.Logger
}

func (rw *Writer) meta(ctx context.Context, code apperr.Code, message string) Meta {
	now := time.Now()
	return Meta{
		ServiceCode: rw.ServiceCode,
		RequestID:   requestctx.RequestID(ctx),
		Timestamp:   now.UnixMilli(),
		Datetime:    timeutil.Format(now),
		Code:        code,
		Message:     message,
	}
}

// OK writes 200 with data (nil data is omitted).
func (rw *Writer) OK(w http.ResponseWriter, r *http.Request, data any) {
	ctx := r.Context()
	rw.write(w, r, http.StatusOK, Body{Meta: rw.meta(ctx, apperr.Success, i18n.Message(ctx, apperr.Success)), Data: data})
}

// Page writes 200 with data and meta.total.
func (rw *Writer) Page(w http.ResponseWriter, r *http.Request, data any, total int64) {
	ctx := r.Context()
	m := rw.meta(ctx, apperr.Success, i18n.Message(ctx, apperr.Success))
	m.Total = &total
	rw.write(w, r, http.StatusOK, Body{Meta: m, Data: data})
}

// Error maps err to a status + envelope (≈ GlobalExceptionHandler).
func (rw *Writer) Error(w http.ResponseWriter, r *http.Request, err error) {
	ctx := r.Context()

	var vErr *apperr.ValidationError
	switch {
	case errors.As(err, &vErr):
		m := rw.meta(ctx, apperr.InvalidParameters, i18n.Message(ctx, apperr.InvalidParameters))
		m.Errors = make([]Violation, 0, len(vErr.Violations))
		for _, v := range vErr.Violations {
			m.Errors = append(m.Errors, Violation{
				Field: v.Field, RejectedValue: v.RejectedValue, Code: v.Code, Message: i18n.Message(ctx, v.Code, v.RejectedValue),
			})
		}
		slices.SortStableFunc(m.Errors, func(a, b Violation) int { return int(a.Code - b.Code) })
		rw.write(w, r, http.StatusBadRequest, Body{Meta: m})
		return

	case errors.Is(err, semaphore.ErrNotAcquired):
		err = apperr.Wrap(err, apperr.TooManyRequests)

	case errors.Is(err, context.Canceled) && ctx.Err() != nil:
		rw.Log.DebugContext(ctx, "client closed request", "error", err)
		return
	}

	appErr, ok := apperr.As(err)
	if !ok {
		appErr = apperr.Wrap(err, apperr.InternalServerError)
	}
	status := appErr.Code.HTTPStatus()
	if status >= http.StatusInternalServerError {
		rw.Log.ErrorContext(ctx, "request failed", "code", appErr.Code, "error", err)
	} else {
		rw.Log.InfoContext(ctx, "request rejected", "code", appErr.Code, "error", err)
	}
	// Never leak internal error details to clients: the message comes from the catalog only.
	m := rw.meta(ctx, appErr.Code, i18n.Message(ctx, appErr.Code, appErr.Args...))
	rw.write(w, r, status, Body{Meta: m})
}

func (rw *Writer) write(w http.ResponseWriter, r *http.Request, status int, body Body) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		rw.Log.WarnContext(r.Context(), "write response failed", "error", err)
	}
}

// HandlerFunc is an http handler that returns an error instead of writing it.
type HandlerFunc func(w http.ResponseWriter, r *http.Request) error

// Handle adapts a HandlerFunc to http.HandlerFunc, rendering returned errors.
func (rw *Writer) Handle(fn HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := fn(w, r); err != nil {
			rw.Error(w, r, err)
		}
	}
}
