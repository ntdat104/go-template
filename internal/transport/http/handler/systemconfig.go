package handler

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/ntdat104/go-template/internal/client/randomuser"
	"github.com/ntdat104/go-template/internal/i18n"
	"github.com/ntdat104/go-template/internal/repository/db"
	"github.com/ntdat104/go-template/internal/service"
	"github.com/ntdat104/go-template/internal/transport/http/response"
	"github.com/ntdat104/go-template/pkg/requestctx"
	"github.com/ntdat104/go-template/pkg/timeutil"
)

// SystemConfig exposes system configurations (DB + outbox) and the external client sample.
type SystemConfig struct {
	rw         *response.Writer
	svc        *service.SystemConfigService
	randomUser *randomuser.Client
}

func NewSystemConfig(rw *response.Writer, svc *service.SystemConfigService, ru *randomuser.Client) *SystemConfig {
	return &SystemConfig{rw: rw, svc: svc, randomUser: ru}
}

func (h *SystemConfig) Routes(r chi.Router) {
	r.Get("/api/v1/system/config", h.rw.Handle(h.list))
	r.Post("/api/v1/system/config", h.rw.Handle(h.create))
	r.Get("/api/v1/randomuser/generate", h.rw.Handle(h.generateUser))
}

// AuditResponse mirrors AbstractResponse of the Java template.
type AuditResponse struct {
	CreatedDateMs       int64  `json:"createdDateMs"`
	CreatedDate         string `json:"createdDate"`
	CreatedDateAgo      string `json:"createdDateAgo"`
	LastModifiedDateMs  int64  `json:"lastModifiedDateMs"`
	LastModifiedDate    string `json:"lastModifiedDate"`
	LastModifiedDateAgo string `json:"lastModifiedDateAgo"`
}

type SystemConfigResponse struct {
	ID    int64   `json:"id"`
	Code  string  `json:"code"`
	Name  *string `json:"name,omitempty"`
	Value *string `json:"value,omitempty"`
	AuditResponse
}

func newAudit(r *http.Request, created, modified time.Time) AuditResponse {
	base, _ := requestctx.Language(r.Context(), i18n.Default).Base()
	now := time.Now()
	return AuditResponse{
		CreatedDateMs:       created.UnixMilli(),
		CreatedDate:         timeutil.Format(created),
		CreatedDateAgo:      timeutil.TimeAgo(created, now, base.String()),
		LastModifiedDateMs:  modified.UnixMilli(),
		LastModifiedDate:    timeutil.Format(modified),
		LastModifiedDateAgo: timeutil.TimeAgo(modified, now, base.String()),
	}
}

func toSystemConfigResponse(r *http.Request, c db.SystemConfiguration) SystemConfigResponse {
	return SystemConfigResponse{
		ID: c.ID, Code: c.Code, Name: c.Name, Value: c.Value,
		AuditResponse: newAudit(r, c.CreatedDate, c.LastModifiedDate),
	}
}

func (h *SystemConfig) list(w http.ResponseWriter, r *http.Request) error {
	items, err := h.svc.List(r.Context())
	if err != nil {
		return err
	}
	out := make([]SystemConfigResponse, 0, len(items))
	for _, it := range items {
		out = append(out, toSystemConfigResponse(r, it))
	}
	h.rw.Page(w, r, out, int64(len(out)))
	return nil
}

func (h *SystemConfig) create(w http.ResponseWriter, r *http.Request) error {
	name, value := "Test", "123"
	created, err := h.svc.Create(r.Context(), service.CreateSystemConfigInput{Name: &name, Value: &value})
	if err != nil {
		return err
	}
	h.rw.OK(w, r, toSystemConfigResponse(r, created))
	return nil
}

func (h *SystemConfig) generateUser(w http.ResponseWriter, r *http.Request) error {
	out, err := h.randomUser.Generate(r.Context())
	if err != nil {
		return err
	}
	h.rw.OK(w, r, out)
	return nil
}
