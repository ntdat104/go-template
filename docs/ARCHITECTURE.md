# Kiến trúc & lựa chọn công nghệ

Tài liệu này ghi lại quá trình brainstorm khi viết lại `template` (Spring Boot 4 / Java 21) sang Go,
các phương án đã cân nhắc và lý do chọn. Mục tiêu: **giữ nguyên năng lực của template Java**
(REST + envelope + i18n error code, PostgreSQL + migration, Redis cache, distributed semaphore,
Kafka outbox/inbox, HTTP client, async) nhưng viết theo **idiom của Go**, không "dịch" Spring sang Go.

## 1. Nguyên tắc

1. **Thư viện chuẩn trước, framework sau.** Go không cần DI container, AOP hay annotation.
   Dependency được nối tay ở một chỗ duy nhất (`internal/app`), dễ đọc, dễ debug, không "magic".
2. **Explicit hơn implicit.** `@Transactional`, `@VersionCache`, `@DistributedLock`, `@Retryable`, `@LogsActivity`, `@Async`
   được thay bằng các lời gọi/wrapper tường minh (`store.InTx`, `versioncache.Load`, `redislock.Do`, `retry.Do`,
   `activitylog.Call`, `runner.Go`) — nhìn code là biết chuyện gì xảy ra và theo thứ tự nào.
3. **`context.Context` xuyên suốt.** Request id, ngôn ngữ, deadline, cancel đều đi qua context
   (thay cho `MDC` / `ThreadLocal` / `LocaleContextHolder`).
4. **12-factor.** Cấu hình qua biến môi trường, log JSON ra stdout, một binary tĩnh, graceful shutdown.
5. **Đúng trước, nhanh sau.** Những chỗ template Java có lỗ hổng về độ tin cậy được sửa (xem mục 5).

## 2. Brainstorm & quyết định

| Hạng mục | Phương án đã cân nhắc | Chọn | Lý do |
|---|---|---|---|
| HTTP router | net/http (1.22+ mux), chi, **gorilla/mux**, gin, echo | **gorilla/mux** | Tương thích `net/http` (middleware, `httptest`), path variable `{id}`, subrouter theo prefix. Middleware toàn cục (request id, access log, recover, gzip...) bọc ngoài router để chạy cả cho 404/405; `middleware.CaptureRoute` lấy route template cho metrics. |
| Truy cập DB | GORM, ent, **sqlx**, sqlc + pgx | **sqlx + lib/pq** | Viết SQL thật trong `internal/repository/db`, map cột → struct qua tag `db`; dùng `database/sql` chuẩn (pool, transaction). Lỗi Postgres qua `*pq.Error`. |
| Migration | golang-migrate, atlas, **goose** | **goose v3** | Migration SQL thuần, nhúng vào binary bằng `embed.FS`, chạy lúc khởi động như Liquibase. |
| Config | **viper**, koanf, caarlos0/env | **viper** | Đọc `.env` (kiểu `env`) + biến môi trường thật (ưu tiên cao hơn), default khai báo tập trung trong `config.go`; giá trị sai kiểu báo lỗi lúc khởi động. Profile `dev/prod` → `APP_ENV`. |
| Logging | zap, zerolog, slog, **logrus** | **logrus** | Structured (`WithFields`), JSON/text formatter; hook gắn `request_id` từ `entry.Context` (`log.WithContext(ctx)`). |
| Errors | stdlib `%w`, **pkg/errors** | **pkg/errors** | `errors.Wrap/Wrapf` thêm ngữ cảnh + stack trace; `errors.Is/As` vẫn dùng được. |
| Auth | golang-jwt, **dgrijalva/jwt-go** | **dgrijalva/jwt-go** | HS256, chặn `alg` khác HS256, kiểm `exp/nbf/iss`. Lưu ý: thư viện đã ngừng bảo trì (CVE-2020-26160 về `aud`, template không dùng `aud`); `golang-jwt/jwt` là bản thay thế cùng API. |
| Validation | tự viết, ozzo-validation, **go-playground/validator** | **validator v10** | Chuẩn de-facto; thêm tag `errcode` để map từng constraint → mã lỗi nghiệp vụ, tag `enum` thay `@ValidEnum`. |
| i18n | go-i18n, **x/text/language + catalog JSON nhúng** | catalog JSON + `x/text` | Chỉ cần tra message theo code + `Accept-Language`; giữ placeholder `{}` như SLF4J để port message cũ. |
| Redis | redigo, rueidis, **go-redis v8** | **go-redis v8** | Client chính thức, pipeline/transaction (WATCH/MULTI)/cluster đầy đủ. Không bọc lại từng lệnh như `RedisService`; chỉ thêm package có giá trị: `versioncache`, `redislock`, `semaphore`. **Không dùng Lua script** (EVAL/EVALSHA): mọi thao tác cần nguyên tử dùng lệnh đơn (`SET NX PX`, `INCR`, `ZADD XX`) hoặc giao dịch lạc quan WATCH/MULTI/EXEC. |
| Cache | `@Cacheable` kiểu cũ, local cache, **version cache trên Redis** | **`pkg/versioncache`** | Giống `@VersionCache` của bản Java: key dữ liệu gắn version, ghi chỉ cần `INCR` version là vô hiệu toàn bộ biến thể của scope đó, không cần SCAN/DEL. Chỉ dùng Redis (không local cache, không pub/sub) nên đúng khi chạy nhiều pod; single-flight trong process chỉ là tối ưu. |
| Distributed lock | redsync, **tự viết** | **`pkg/redislock`** | `SET NX PX` + token chủ sở hữu, watchdog gia hạn lease khi đang giữ (≈ Redisson `leaseTime=-1`), nhả bằng WATCH/GET/MULTI/DEL (chỉ chủ sở hữu mới xoá được), không Lua. |
| Retry | avast/retry-go, cenkalti/backoff, **tự viết** | **`pkg/retry`** | Vài chục dòng, cùng tham số với Spring `@Retryable` (maxRetries, delay, jitter, multiplier, maxDelay); bọc **ngoài** `store.InTx` nên mỗi lần thử là một transaction mới. |
| Activity log | interceptor riêng từng handler, **middleware + wrapper** | **`pkg/activitylog`** | Middleware mux cho mọi route `/api/**` (≈ `@LogsActivity(type = HTTP)`), `activitylog.Call/Run` cho method service (≈ `@LogsActivity`). Lỗi serialize không bao giờ làm hỏng request. |
| Distributed semaphore | redsync (chỉ là lock), port Redisson RSemaphore (counter), **ZSET + lease** | **Tự viết: Redis sorted set + lease + watchdog** | Semaphore kiểu counter (Redisson) **rò permit** nếu instance chết khi đang giữ. ZSET lưu thời điểm hết hạn của từng holder, tự dọn holder chết; watchdog gia hạn lease khi tác vụ chạy lâu. Dùng `TIME` của Redis ⇒ không phụ thuộc lệch đồng hồ giữa các máy. |
| Local semaphore | channel, **x/sync/semaphore** | **x/sync/semaphore** | Weighted semaphore FIFO-fair, hỗ trợ `context` (timeout/cancel) ⇒ tương đương `Semaphore(n, true)`. |
| Kafka | **Shopify/sarama**, confluent-kafka-go (cgo), franz-go | **Shopify/sarama** | Pure Go (image distroless). SyncProducer idempotent (`acks=all`, LZ4), ConsumerGroup mark offset sau khi xử lý xong (at-least-once), ClusterAdmin tạo topic. Kafka 4.x đã bỏ request version cũ: đặt `KAFKA_VERSION` ≥ 2.1 và `Consumer.Offsets.Retention` ≠ 0 để sarama dùng OffsetCommit v2. |
| HTTP client (Feign) | resty, go-retryablehttp, **net/http** | **net/http + RoundTripper** | Client typed nhỏ gọn; transport dùng chung có timeout, pool, log, propagate `X-Request-ID`. |
| Async (`@Async`) | thư viện worker pool | **goroutine + `async.Runner` / `async.Pool`** | Goroutine ≈ virtual thread. `Runner` theo dõi task để shutdown không mất việc; `Pool` = số worker cố định + hàng đợi có giới hạn (≈ `ThreadPoolTaskExecutor`) cho việc nặng CPU. |
| DI | wire, fx, dig, **nối tay** | **nối tay** trong `internal/app` | Ít dependency, compile-time safe, đọc từ trên xuống là thấy toàn bộ đồ thị phụ thuộc. |
| Metrics | OpenTelemetry, **Prometheus client** | **Prometheus** `/actuator/prometheus` | Đủ cho template; có thể thêm OTel tracing sau. |
| Lint/format (Spotless) | **golangci-lint v2** (gofumpt + goimports) | golangci-lint | Một công cụ cho cả format lẫn ~15 linter (gosec, errorlint, contextcheck, noctx...). |
| Image | alpine, scratch, **distroless static nonroot** | **distroless** | Binary tĩnh `CGO_ENABLED=0`, không shell, chạy non-root; tzdata nhúng vào binary. |

## 3. Cấu trúc thư mục

```
cmd/
  api/            entrypoint service (HTTP + consumer + relay)
  migrate/        CLI migration (up/down/status/create)
db/
  migrations/     *.sql (goose) — nguồn sự thật của schema, được embed vào binary
internal/                         (code nghiệp vụ, không cho module khác import)
  app/            composition root: tạo dependency, Run, graceful shutdown
  config/         struct cấu hình từ env
  domain/         enum + hằng số nghiệp vụ, không phụ thuộc hạ tầng
  apperr/         mã lỗi 7 chữ số (3 số đầu = HTTP status) + kiểu lỗi
  i18n/           catalog message en/vi (embed)
  repository/     Store + transaction (InTx/AfterCommit); db/ = model + câu SQL viết tay trên sqlx
  service/        use case (system config, version cache demo, products/locking, semaphore)
  messaging/
    outbox/       transactional outbox + relay
    inbox/        idempotent consumer + sweeper
  client/         HTTP client tới hệ thống ngoài
  platform/       khởi tạo hạ tầng: logger, postgres, redis, kafka, httpclient
  transport/http/ router, middleware, handler, response envelope, bind/validate
pkg/                              (thư viện tái sử dụng, không biết gì về nghiệp vụ)
  async/ versioncache/ redislock/ retry/ activitylog/ semaphore/ requestctx/ timeutil/ idgen/
```

Chiều phụ thuộc: `transport → service → repository/messaging → platform`, `domain`/`apperr` ở lõi.
Handler không chứa nghiệp vụ; service không biết HTTP.

## 4. Bảng đối chiếu Java → Go

| Java (template) | Go (go-template) |
|---|---|
| `TemplateApplication` + log banner | `cmd/api/main.go` + `app.logStartup` |
| `application*.yml`, profile dev/prod | `internal/config` (env), `APP_ENV` |
| Liquibase changelog | `db/migrations/*.sql` (goose, chạy khi start nếu `DB_MIGRATE_ON_START=true`) |
| JPA entity + `JpaRepository` | `internal/repository/db` (sqlx) |
| `@EnableJpaAuditing` / `AuditorAware` | cột `created_by/last_modified_by` = `requestctx.Actor(ctx, "system")` |
| `TransactionTemplate` + `TransactionSynchronization.afterCommit` | `store.InTx(ctx, func(ctx, tx) error)` + `tx.AfterCommit(fn)` |
| `BaseResponse` / `Meta` / `ErrorViolation` | `transport/http/response` (JSON giữ nguyên tên trường) |
| `ErrorCode` enum + `errors*.properties` | `apperr.Code` + `i18n/locales/{en,vi}.json` |
| `GlobalExceptionHandler` | `response.Writer.Error` + `rw.Handle(func(w, r) error)` |
| `@Valid` + `@NotBlank(message="4000012")` + `@ValidEnum` | `validate:"required"` + `errcode:"required=4000012"` + tag `enum` |
| `RequestIdFilter` + MDC | `middleware.RequestID` + `requestctx` + logrus hook |
| `@Async` (virtual thread) / `platformThreadExecutor` | `async.Runner.Go` / `async.Pool.Submit` |
| `@EnableScheduling` | `async.Every(ctx, interval, fn)` |
| `@VersionCache` / `@BumpVersion` (`VersionCacheAspect`) | `versioncache.Load[T](ctx, cache, key, loader)` / `cache.Bump` / `cache.BumpAfterCommit(ctx, tx, ...)` |
| `CacheKey` (entity + TTL, `GLOBAL`) | `domain.CacheUser`, `domain.CacheSetting`, `domain.CacheScopeGlobal` |
| `@LogsActivity(type = HTTP)` | `activitylog.Logger.Middleware` (gắn trong `NewRouter` cho `/api/**`) |
| `@LogsActivity` (METHOD) | `activitylog.Call[T]` / `activitylog.Run` trong service |
| `@DistributedLock` + `DistributedLockTemplate` (Redisson) | `redislock.Do[T](ctx, client, key, wait, fn)` (+ `service.withLock` map timeout → `4090001`) |
| `@Retryable` + `RetryConfig.OptimisticLock` | `retry.DoValue(ctx, domain.OptimisticLockRetry, isConcurrentModification, ...)` |
| `@Version` (JPA) | cột `version` + `UPDATE ... WHERE id = @id AND version = @version RETURNING *` (0 dòng ⇒ `4090003`) |
| `AspectOrder` | thứ tự lồng hàm trong service: `activitylog.Call` → `versioncache.Load` / `retry.Do` / `withLock` → `store.InTx` |
| `RedisService` | go-redis v8 trực tiếp (đã bỏ demo `/api/v1/redis/demo`, `/manual`, `/caffein`) |
| `SemaphoreTemplate` | `semaphore.NewLocal` + `semaphore.Do` / `DoWithTimeout` |
| `DistributedSemaphoreTemplate` (Redisson) | `semaphore.NewDistributed` (ZSET + lease) |
| `@FeignClient` | `internal/client/randomuser` + `platform/httpclient` |
| `KafkaConfiguration` + `@KafkaListener` | `platform/kafka` (sarama) |
| `OutboxEventService` / `OutboxEventPublisher` | `messaging/outbox` |
| `InboxEventConsumer` / `InboxProcessor` | `messaging/inbox` |
| Actuator health/liveness/readiness | `/actuator/health{,/liveness,/readiness}` (giữ nguyên path) |
| Spotless + checkstyle | golangci-lint v2 (`make fmt`, `make lint`) |

## 5. Những điểm cải tiến so với bản Java

**Độ tin cậy của outbox/inbox**
- *Java:* nếu gửi Kafka lỗi, event nằm ở `FAILED` mãi mãi; nếu app chết giữa chừng, event kẹt ở `SENDING`.
  *Go:* thêm **relay** định kỳ claim event `PENDING/FAILED/SENDING` quá hạn bằng
  `FOR UPDATE SKIP LOCKED` (chạy nhiều instance an toàn), có `attempts`, `last_error`, giới hạn số lần thử.
- *Java:* inbox kiểm tra `existsByKey` rồi mới insert ⇒ race condition khi 2 consumer nhận trùng.
  *Go:* `UNIQUE(kafka_key)` + `INSERT ... ON CONFLICT DO NOTHING` ⇒ idempotent thật sự.
- Inbox có **sweeper** xử lý lại event lỗi/kẹt; handler bị panic không làm chết consumer.

**Kafka consumer**
- Commit offset thủ công **sau khi** xử lý, song song theo partition, tuần tự trong partition (giữ thứ tự theo key).
- Retry exponential backoff (500ms ×2, tối đa 10s, tổng 60s — giống `DefaultErrorHandler`), hết lượt thì
  đẩy sang **dead-letter topic** `<topic>.DLT` kèm header lỗi (Java chỉ log rồi bỏ qua).
- `BlockRebalanceOnPoll` ⇒ không xử lý trùng khi rebalance; topic được tạo tường minh (tắt auto-create).

**Distributed semaphore** không rò permit khi instance crash (xem mục 2), không dùng Lua (WATCH/MULTI/EXEC); `permits` áp dụng mỗi lần gọi
(Redisson `trySetPermits` chỉ có tác dụng lần đầu — phải xoá key mới đổi được).

**HTTP**
- Lỗi 5xx không còn trả `ex.getMessage()` cho client (tránh lộ thông tin nội bộ); chi tiết chỉ nằm trong log.
- Mã lỗi `502/503` map đúng HTTP status (Java rơi vào `default -> 400`).
- JSON sai cú pháp trả `400 INVALID_PARAMETERS` thay vì 500; giới hạn kích thước body; timeout mỗi request.
- Không dùng middleware "real IP" tin header `X-Forwarded-For` (dễ giả mạo).

**Vận hành**
- Graceful shutdown có thứ tự: readiness → `OUT_OF_SERVICE`, chờ LB rút traffic (`HTTP_SHUTDOWN_DELAY`),
  drain HTTP, dừng consumer (commit batch đang xử lý), chờ task async, flush producer, đóng pool.
- ID dùng UUIDv7 (có thứ tự thời gian ⇒ index B-tree gọn hơn UUIDv4), vẫn 32 ký tự hex như cũ.
- Timestamp dùng `TIMESTAMPTZ`; tên cột Kafka đổi thành `kafka_partition/kafka_offset/...` để tránh từ khoá SQL.
- docker-compose tách listener Kafka nội bộ/ngoài (bản Java chỉ có 1 listener `localhost`, container khác không kết nối được).

## 6. Mở rộng tiếp theo (gợi ý)

- Tracing OpenTelemetry (otelhttp, otelsql, otelsarama).
- Integration test bằng testcontainers-go (Postgres/Redis/Kafka thật) cho repository và outbox.
- AuthN/AuthZ middleware (JWT) và set `requestctx.WithActor` để audit đúng người dùng.
- OpenAPI (oapi-codegen) nếu cần contract-first.
