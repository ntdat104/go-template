package handler

import (
	"net/http"

	"github.com/gorilla/mux"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/transport/http/bind"
	"github.com/ntdat104/go-template/internal/transport/http/middleware"
	"github.com/ntdat104/go-template/internal/transport/http/response"
	"github.com/ntdat104/go-template/pkg/jwtauth"
	"github.com/ntdat104/go-template/pkg/timeutil"
)

type Auth struct {
	rw         *response.Writer
	tokens     *jwtauth.Manager
	demoIssuer bool
}

func NewAuth(rw *response.Writer, tokens *jwtauth.Manager, demoIssuer bool) *Auth {
	return &Auth{rw: rw, tokens: tokens, demoIssuer: demoIssuer}
}

func (h *Auth) Routes(r *mux.Router) {
	if h.demoIssuer {
		r.HandleFunc("/api/v1/auth/token", h.rw.Handle(h.issue)).Methods(http.MethodPost)
	}
	protected := r.PathPrefix("/api/v1/auth").Subrouter()
	protected.Use(middleware.Auth(h.rw, h.tokens))
	protected.HandleFunc("/me", h.rw.Handle(h.me)).Methods(http.MethodGet)
}

type IssueTokenRequest struct {
	Username string   `json:"username" validate:"required,max=64" errcode:"4000009"`
	Roles    []string `json:"roles"`
}

type TokenResponse struct {
	AccessToken string `json:"accessToken"`
	TokenType   string `json:"tokenType"`
	ExpiresAt   string `json:"expiresAt"`
	ExpiresAtMs int64  `json:"expiresAtMs"`
}

func (h *Auth) issue(w http.ResponseWriter, r *http.Request) error {
	var req IssueTokenRequest
	if err := bind.JSON(r, &req); err != nil {
		return err
	}
	token, exp, err := h.tokens.Issue(req.Username, req.Roles...)
	if err != nil {
		return err
	}
	h.rw.OK(w, r, TokenResponse{
		AccessToken: token, TokenType: "Bearer", ExpiresAt: timeutil.Format(exp), ExpiresAtMs: exp.UnixMilli(),
	})
	return nil
}

func (h *Auth) me(w http.ResponseWriter, r *http.Request) error {
	claims, ok := jwtauth.FromContext(r.Context())
	if !ok {
		return apperr.New(apperr.Unauthorized)
	}
	h.rw.OK(w, r, map[string]any{
		"subject":   claims.Subject,
		"roles":     claims.Roles,
		"issuer":    claims.Issuer,
		"expiresAt": claims.ExpiresAt,
	})
	return nil
}
