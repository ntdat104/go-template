# go-template

Service template in Go — a rewrite of the Spring Boot `template` project.

**Stack:** Go 1.26 · gorilla/mux · sqlx + lib/pq · goose · go-redis/v8 · Shopify/sarama (Kafka) · logrus · viper · pkg/errors · dgrijalva/jwt-go · validator · Prometheus

Why these choices, the folder layout and the Java → Go mapping are in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Features

- REST API with a standard `{meta, data}` envelope, business error codes and i18n messages (`Accept-Language: en|vi`)
- Request validation with per-constraint error codes (`errcode` struct tag)
- PostgreSQL with hand-written SQL on sqlx (`internal/repository/db`), embedded migrations (goose), explicit transactions with after-commit hooks
- JWT (HS256) auth middleware (`pkg/jwtauth`, `middleware.Auth`), demo endpoints `POST /api/v1/auth/token` and `GET /api/v1/auth/me`
- Transactional **outbox** → Kafka → idempotent **inbox**, with relay/sweeper, retries and dead-letter topic
- Redis **version cache** (`pkg/versioncache`): versioned data keys, O(1) invalidation by `INCR`, per-instance single-flight, fallback to the loader when Redis fails
- **Activity log** for every `/api/**` request and for service methods (`pkg/activitylog`)
- Locking demo on `products`: optimistic lock (version column + retry around `store.InTx`) and Redis distributed lock with watchdog (`pkg/redislock`); see [docs/LOCKING-GUIDE.md](docs/LOCKING-GUIDE.md)
- No Redis Lua scripts anywhere: single commands or WATCH/MULTI/EXEC only
- Browser test console [`index.html`](index.html) (58 checks, set Base URL to the nginx prefix)
- Local and distributed (Redis) semaphores, leak-free on crashes
- Outbound HTTP client with timeouts and request-id propagation
- Background goroutines and bounded worker pool, both drained on shutdown
- Health probes (`/actuator/health`, `/liveness`, `/readiness`), Prometheus metrics (`/actuator/prometheus`)
- Structured JSON logs with request id, graceful shutdown, distroless non-root image

## Quick start

```bash
make env          # create .env from .env.example
make infra-up     # postgres, redis, kafka (+ redis-insight :5540, kafka-ui :8081)
make run          # migrations run on startup, API on :8080
```

Then try the requests in [`api.http`](api.http) (VS Code REST Client / IntelliJ HTTP client).

Everything in Docker, app included:

```bash
make up           # docker compose --profile app up -d --build
```

This also starts nginx in front of the app: `http://localhost/template/...` → app `/...`, with CORS,
per-IP rate limiting and request-id propagation. See [docs/NGINX-SETUP-GUIDE.md](docs/NGINX-SETUP-GUIDE.md).

No `make`? Every target is a one-liner in the [Makefile](Makefile), e.g. `go run ./cmd/api`.

## Common tasks

| Task | Command |
|---|---|
| Run tests | `make test` (race detector enabled when gcc is available) |
| Lint / format | `make lint` / `make fmt` |
| New migration | `make migrate-create name=add_users` then edit `db/migrations/*_add_users.sql` |
| Apply / roll back / status | `make migrate-up` / `make migrate-down` / `make migrate-status` |
| Build binaries / image | `make build` / `make docker-build` |

## Adding a feature (example: `orders`)

1. Migration: `make migrate-create name=create_orders`, write the `CREATE TABLE`.
2. Queries: add `internal/repository/db/orders.go` — a model with `db:"..."` tags and `Queries` methods using `sqlx.GetContext` / `sqlx.SelectContext` / `ExecContext`.
3. Error codes: add constants in `internal/apperr/code.go` and messages in `internal/i18n/locales/{en,vi}.json`.
4. Service: `internal/service/order.go` — use `store.InTx` for writes, `outbox.Enqueue` to emit events.
5. Handler: `internal/transport/http/handler/order.go` with a `Routes(r *mux.Router)` method (wrap a subrouter with `middleware.Auth` to require a JWT); return errors, don't write them.
6. Wire it in `internal/app/app.go` (`NewRouter(..., handler.NewOrder(...))`).
7. Consuming events: `inbox.Register(domain.EventX, processor)` — processors must be idempotent.

## Configuration

All settings are environment variables (see [.env.example](.env.example) and `internal/config/config.go` for
every option and its default). Real env vars override `.env`; `.env` is never baked into the image.

## Response format

```json
{
  "meta": {
    "serviceCode": "template",
    "requestId": "01a10c71d0867261b71b74b3de71cfd0",
    "timestamp": 1791210147974,
    "datetime": "2026-10-05 21:22:27.974",
    "code": 4000010,
    "message": "Invalid parameter",
    "errors": [{ "field": "channel", "rejectedValue": "FAX", "code": 4000031, "message": "Invalid channel FAX" }]
  }
}
```

Error codes have 7 digits; the first three are the HTTP status (`4000010` → 400, `4040001` → 404).
