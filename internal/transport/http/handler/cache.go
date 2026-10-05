package handler

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/maypok86/otter/v2"
	"github.com/redis/go-redis/v9"

	"github.com/ntdat104/go-template/internal/service"
	"github.com/ntdat104/go-template/internal/transport/http/response"
)

// Cache demonstrates the in-process cache (otter ≈ Caffeine) and Redis.
type Cache struct {
	rw    *response.Writer
	local *otter.Cache[string, string]
	users *service.UserCacheService
	rdb   redis.UniversalClient
	log   *slog.Logger
}

func NewCache(rw *response.Writer, users *service.UserCacheService, rdb redis.UniversalClient, log *slog.Logger) *Cache {
	return &Cache{
		rw: rw,
		local: otter.Must(&otter.Options[string, string]{
			MaximumSize:      1_000,
			ExpiryCalculator: otter.ExpiryWriting[string, string](10 * time.Minute),
		}),
		users: users,
		rdb:   rdb,
		log:   log,
	}
}

func (h *Cache) Routes(r chi.Router) {
	r.Get("/api/v1/caffein/put", h.rw.Handle(h.localPut))
	r.Get("/api/v1/caffein/get-if-present", h.rw.Handle(h.localGetIfPresent))
	r.Get("/api/v1/caffein/get", h.rw.Handle(h.localGet))
	r.Get("/api/v1/caffein/invalidate", h.rw.Handle(h.localInvalidate))

	r.Get("/api/v1/redis/demo", h.rw.Handle(h.redisDemo))
	r.Get("/api/v1/redis/manual/{id}", h.rw.Handle(h.getManual))
	r.Delete("/api/v1/redis/manual/{id}", h.rw.Handle(h.evictManual))
	r.Get("/api/v1/redis/{id}", h.rw.Handle(h.getCached))
	r.Delete("/api/v1/redis/{id}", h.rw.Handle(h.evictCached))
}

func (h *Cache) localPut(w http.ResponseWriter, r *http.Request) error {
	h.local.Set("user_101", "Nguyễn Văn A")
	h.rw.OK(w, r, nil)
	return nil
}

func (h *Cache) localGetIfPresent(w http.ResponseWriter, r *http.Request) error {
	name, ok := h.local.GetIfPresent("user_101")
	if !ok {
		h.rw.OK(w, r, nil)
		return nil
	}
	h.rw.OK(w, r, name)
	return nil
}

// localGet loads on miss; concurrent misses for the same key share one load.
func (h *Cache) localGet(w http.ResponseWriter, r *http.Request) error {
	name, err := h.local.Get(r.Context(), "user_102", otter.LoaderFunc[string, string](
		func(ctx context.Context, key string) (string, error) {
			h.log.InfoContext(ctx, "fetching from DB", "key", key)
			return "Trần Thị B", nil
		}))
	if err != nil {
		return err
	}
	h.rw.OK(w, r, name)
	return nil
}

func (h *Cache) localInvalidate(w http.ResponseWriter, r *http.Request) error {
	h.local.Invalidate("user_101")
	h.local.InvalidateAll()
	h.rw.OK(w, r, nil)
	return nil
}

func timed(start time.Time, result string) string {
	return fmt.Sprintf("%s (Thời gian xử lý: %d ms)", result, time.Since(start).Milliseconds())
}

func (h *Cache) getCached(w http.ResponseWriter, r *http.Request) error {
	start := time.Now()
	v, err := h.users.GetUser(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		return err
	}
	h.rw.OK(w, r, timed(start, v))
	return nil
}

func (h *Cache) evictCached(w http.ResponseWriter, r *http.Request) error {
	id := chi.URLParam(r, "id")
	if err := h.users.UpdateUser(r.Context(), id, "Updated Name"); err != nil {
		return err
	}
	h.rw.OK(w, r, "Đã xóa cache cho userId: "+id)
	return nil
}

func (h *Cache) getManual(w http.ResponseWriter, r *http.Request) error {
	start := time.Now()
	v, err := h.users.GetUserManual(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		return err
	}
	h.rw.OK(w, r, timed(start, v))
	return nil
}

func (h *Cache) evictManual(w http.ResponseWriter, r *http.Request) error {
	id := chi.URLParam(r, "id")
	if err := h.users.EvictUserManual(r.Context(), id); err != nil {
		return err
	}
	h.rw.OK(w, r, "Đã xóa key redis cho userId: "+id)
	return nil
}

// redisDemo shows the common data structures with go-redis directly (no wrapper needed).
func (h *Cache) redisDemo(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	type kv struct {
		Key   string `json:"key"`
		Value any    `json:"value"`
	}
	var out []kv
	add := func(k string, v any) { out = append(out, kv{k, v}) }

	// One round-trip for the whole demo.
	pipe := h.rdb.TxPipeline()
	pipe.Set(ctx, "demo:string", "Nguyễn Văn A", 5*time.Minute)
	str := pipe.Get(ctx, "demo:string")
	ttl := pipe.TTL(ctx, "demo:string")
	pipe.Del(ctx, "demo:counter", "demo:list", "demo:set")
	pipe.IncrBy(ctx, "demo:counter", 1)
	counter := pipe.IncrBy(ctx, "demo:counter", 2)
	pipe.HSet(ctx, "demo:hash", "name", "Trần Thị B", "age", 30)
	hash := pipe.HGetAll(ctx, "demo:hash")
	pipe.RPush(ctx, "demo:list", "job-1", "job-2")
	list := pipe.LRange(ctx, "demo:list", 0, -1)
	popped := pipe.LPop(ctx, "demo:list")
	pipe.SAdd(ctx, "demo:set", "a", "b", "a")
	set := pipe.SMembers(ctx, "demo:set")
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	// SET NX PX: only the first caller gets the lock.
	locked, err := h.rdb.SetNX(ctx, "demo:lock", "owner-1", 30*time.Second).Result()
	if err != nil {
		return err
	}

	add("string", str.Val())
	add("ttlSeconds", int64(ttl.Val().Seconds()))
	add("counter", counter.Val())
	add("hash", hash.Val())
	add("list", list.Val())
	add("popped", popped.Val())
	add("set", set.Val())
	add("acquiredLock", locked)
	h.rw.OK(w, r, out)
	return nil
}
