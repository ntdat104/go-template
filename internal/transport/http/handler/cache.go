package handler

import (
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/gorilla/mux"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/service"
	"github.com/ntdat104/go-template/internal/transport/http/bind"
	"github.com/ntdat104/go-template/internal/transport/http/response"
)

type Cache struct {
	rw    *response.Writer
	users *service.UserCacheService
}

func NewCache(rw *response.Writer, users *service.UserCacheService) *Cache {
	return &Cache{rw: rw, users: users}
}

func (h *Cache) Routes(r *mux.Router) {
	r.HandleFunc("/api/v1/redis/profiles", h.rw.Handle(h.getUserProfile)).Methods(http.MethodGet)
	r.HandleFunc("/api/v1/redis/profiles", h.rw.Handle(h.updateUserProfile)).Methods(http.MethodPut)
	r.HandleFunc("/api/v1/redis/settings", h.rw.Handle(h.getGlobalSettings)).Methods(http.MethodGet)
	r.HandleFunc("/api/v1/redis/settings/{key}", h.rw.Handle(h.getGlobalSetting)).Methods(http.MethodGet)
	r.HandleFunc("/api/v1/redis/settings/{key}", h.rw.Handle(h.updateGlobalSetting)).Methods(http.MethodPut)
	r.HandleFunc("/api/v1/redis/{id}", h.rw.Handle(h.getUser)).Methods(http.MethodGet)
	r.HandleFunc("/api/v1/redis/{id}", h.rw.Handle(h.evictUser)).Methods(http.MethodDelete)
}

type UserReference struct {
	ID string `json:"id" validate:"required" errcode:"4000009"`
}

type UserProfileQuery struct {
	User          *UserReference `json:"user"          validate:"required" errcode:"4000009"`
	Language      string         `json:"language"`
	IncludeDetail bool           `json:"includeDetail"`
}

type UpdateUserProfileRequest struct {
	User        *UserReference `json:"user"        validate:"required" errcode:"4000009"`
	DisplayName string         `json:"displayName" validate:"required" errcode:"4000010"`
}

func (h *Cache) getUser(w http.ResponseWriter, r *http.Request) error {
	start := time.Now()
	v, err := h.users.GetUserByID(r.Context(), mux.Vars(r)["id"])
	if err != nil {
		return err
	}
	h.rw.OK(w, r, fmt.Sprintf("%s (Thời gian xử lý: %d ms)", v, time.Since(start).Milliseconds()))
	return nil
}

func (h *Cache) evictUser(w http.ResponseWriter, r *http.Request) error {
	id := mux.Vars(r)["id"]
	if err := h.users.UpdateUser(r.Context(), id, "Updated Name"); err != nil {
		return err
	}
	h.rw.OK(w, r, "Đã xóa cache cho userId: "+id)
	return nil
}

func bindUserProfileQuery(r *http.Request) (UserProfileQuery, error) {
	query := r.URL.Query()
	q := UserProfileQuery{Language: "vi"}
	if query.Has("user.id") {
		q.User = &UserReference{ID: query.Get("user.id")}
	}
	if query.Has("language") {
		q.Language = query.Get("language")
	}
	if raw := query.Get("includeDetail"); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return q, apperr.Wrap(err, apperr.InvalidParameters)
		}
		q.IncludeDetail = v
	}
	return q, bind.Struct(&q)
}

func (h *Cache) getUserProfile(w http.ResponseWriter, r *http.Request) error {
	q, err := bindUserProfileQuery(r)
	if err != nil {
		return err
	}
	profile, err := h.users.GetUserProfile(r.Context(), service.UserProfileQuery{
		UserID: q.User.ID, Language: q.Language, IncludeDetail: q.IncludeDetail,
	})
	if err != nil {
		return err
	}
	h.rw.OK(w, r, profile)
	return nil
}

func (h *Cache) updateUserProfile(w http.ResponseWriter, r *http.Request) error {
	var req UpdateUserProfileRequest
	if err := bind.JSON(r, &req); err != nil {
		return err
	}
	if err := h.users.UpdateUserProfile(r.Context(), service.UpdateUserProfileInput{
		UserID: req.User.ID, DisplayName: req.DisplayName,
	}); err != nil {
		return err
	}
	h.rw.OK(w, r, "Đã tăng version cache cho userId: "+req.User.ID)
	return nil
}

func (h *Cache) getGlobalSettings(w http.ResponseWriter, r *http.Request) error {
	settings, err := h.users.GetGlobalSettings(r.Context())
	if err != nil {
		return err
	}
	h.rw.OK(w, r, settings)
	return nil
}

func (h *Cache) getGlobalSetting(w http.ResponseWriter, r *http.Request) error {
	v, err := h.users.GetGlobalSetting(r.Context(), mux.Vars(r)["key"])
	if err != nil {
		return err
	}
	h.rw.OK(w, r, v)
	return nil
}

func (h *Cache) updateGlobalSetting(w http.ResponseWriter, r *http.Request) error {
	if !r.URL.Query().Has("value") {
		return apperr.New(apperr.MissingRequestParam, "value")
	}
	value := r.URL.Query().Get("value")
	if err := h.users.UpdateGlobalSetting(r.Context(), mux.Vars(r)["key"], value); err != nil {
		return err
	}
	h.rw.OK(w, r, "Đã tăng version cache global cho setting")
	return nil
}
