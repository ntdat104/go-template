# Hướng dẫn chọn và dùng lock (Optimistic lock / Distributed lock)

Service chạy nhiều pod trên k8s, nên mọi cơ chế lock trong process (`sync.Mutex`, `singleflight`, channel) **không** bảo vệ được dữ liệu dùng chung giữa các pod. Chúng chỉ được dùng để tối ưu (giảm tải trong một pod), không bao giờ để đảm bảo tính đúng. Có hai cơ chế dùng được, và nguồn sự thật cuối cùng luôn là DB.

## 1. Chọn cơ chế nào

| Tình huống | Chọn | Lý do |
|---|---|---|
| Tranh chấp thấp, xung đột hiếm (sửa hồ sơ, cập nhật cấu hình) | Optimistic lock | Không tốn round-trip Redis, không chặn ai |
| Người dùng sửa form dựa trên dữ liệu đã xem | Optimistic lock + version từ client, **không retry** | Phải báo cho người dùng tải lại, không được tự ghi đè |
| Tranh chấp cao trên cùng 1 bản ghi (trừ kho hàng hot, flash sale) | Distributed lock (+ cột `version` làm chốt chặn) | Xếp hàng thay vì retry dồn dập |
| Gọi hệ thống ngoài không idempotent, job chỉ được chạy 1 pod | Distributed lock | Không có version DB để so sánh |
| Ràng buộc đơn giản, 1 câu lệnh (`stock = stock - $1 WHERE stock >= $1`) | Atomic update ở DB | Nhanh nhất, không cần lock |

Distributed lock **không** thay thế được ràng buộc ở DB: Redis failover, GC pause dài, mạng chập chờn hoặc lease hết hạn đều có thể khiến 2 pod cùng giữ lock. Vì vậy bảng vẫn có cột `version` (mọi `UPDATE` đều có `WHERE version = @version`) và DB vẫn có `CHECK`/`UNIQUE` constraint.

## 2. Thành phần trong repo

| Thành phần | Vị trí | Vai trò |
|---|---|---|
| Migration `products` | `db/migrations/00004_products.sql` | Cột `version BIGINT NOT NULL DEFAULT 0`, `UNIQUE (code)`, `CHECK (stock >= 0)` |
| Query có version guard | `internal/repository/db/products.go` (`UpdateProductStock`, `UpdateProductDetails`) | `UPDATE ... SET version = version + 1 WHERE id = @id AND version = @version RETURNING *`; 0 dòng (`sql.ErrNoRows`) = xung đột |
| `pkg/retry` | `retry.Do` / `retry.DoValue` | Retry có backoff: `MaxRetries`, `Delay`, `Jitter`, `Multiplier`, `MaxDelay` (tham số giống Spring `@Retryable`) |
| `domain.OptimisticLockRetry` | `internal/domain/constants.go` | Cấu hình dùng chung: 5 lần, 20ms, x2, jitter 10ms, tối đa 200ms |
| `pkg/redislock` | `redislock.Client`, `redislock.Do[T]` | Lock Redis: `SET lock:{key} token NX PX lease`, watchdog gia hạn lease mỗi `lease/3` khi đang giữ, nhả bằng WATCH/GET/MULTI/DEL (chỉ chủ sở hữu token mới xoá được). **Không dùng Lua** |
| `service.withLock` | `internal/service/product.go` | Bọc `redislock.Do`, đổi `*redislock.TimeoutError` thành `4090001 RESOURCE_LOCKED` (tham số = key không có prefix `lock:`) |
| `domain.LockResourceProduct`, `domain.LockProductWait` | `internal/domain/constants.go` | Tên resource và thời gian chờ; key Redis = `lock:{resource}:{key}` |
| Mã lỗi 409 | `internal/apperr/code.go` | Hết retry hoặc version lệch → `4090003 CONCURRENT_MODIFICATION`; chờ lock quá hạn → `4090001 RESOURCE_LOCKED`; trùng mã → `4090004 PRODUCT_ALREADY_EXISTS` |

Log: `[LOCK_ACQUIRED] key=...`, `[LOCK_RELEASED] key=...`, `[LOCK_TIMEOUT] key=..., waitTime=3000 MILLISECONDS`, `[LOCK_LEASE_EXPIRED] key=... expired before the action finished`, `[OPTIMISTIC_RETRY]` (debug).

## 3. Thứ tự lớp bọc (rất quan trọng)

Go không có AOP; thứ tự được thể hiện bằng cách lồng hàm, đọc từ ngoài vào trong:

```go
func (s *ProductService) PurchaseWithOptimisticLock(ctx context.Context, code string, qty int32) (db.Product, error) {
	return activitylog.Call(ctx, s.activity, "ProductService.PurchaseWithOptimisticLock", args,  // ≈ @LogsActivity
		func(ctx context.Context) (db.Product, error) {
			return retry.DoValue(ctx, domain.OptimisticLockRetry, isConcurrentModification, ...,  // ≈ @Retryable
				func(ctx context.Context) (db.Product, error) { return s.purchase(ctx, code, qty) })  // store.InTx bên trong
		})
}

func (s *ProductService) PurchaseWithDistributedLock(ctx context.Context, code string, qty int32) (db.Product, error) {
	return activitylog.Call(ctx, s.activity, "ProductService.PurchaseWithDistributedLock", args,  // ≈ @LogsActivity
		func(ctx context.Context) (db.Product, error) {
			return withLock(ctx, s.locks, productLockKey(code),                                      // ≈ @DistributedLock
				func(ctx context.Context) (db.Product, error) { return s.purchase(ctx, code, qty) })  // store.InTx bên trong
		})
}
```

Thứ tự tương đương bản Java: activity log ngoài cùng → version cache → distributed lock → transaction. Retry bọc cả transaction.

- **Retry phải bọc ngoài transaction**: mỗi lần retry là một `store.InTx` mới, đọc lại bản ghi với version mới. Retry bên trong transaction cũ chỉ đọc lại snapshot cũ.
- **Lock phải bọc ngoài transaction**: thứ tự đúng là lock → begin → commit → unlock. Nếu unlock trước commit, pod khác lấy được lock và đọc dữ liệu chưa commit. Không bao giờ gọi `redislock.Do` từ bên trong callback của `store.InTx`.
- **Bump version cache sau commit**: trong transaction dùng `cache.BumpAfterCommit(ctx, tx, entity, scope)` (đăng ký qua `tx.AfterCommit`), không bump trực tiếp.

## 4. Quy tắc khi thêm mới

1. Bảng có cập nhật đồng thời thì luôn có cột `version BIGINT NOT NULL DEFAULT 0`, và mọi query `UPDATE` đều `WHERE id = @id AND version = @version` + `version = version + 1` + `RETURNING *`.
2. `sql.ErrNoRows` từ query có version guard nghĩa là xung đột: trả `apperr.ConcurrentModification`, không trả 404.
3. Chỉ retry xung đột version (`isConcurrentModification`). Lỗi nghiệp vụ (hết hàng `4000050`, không tồn tại `4040006`...) không được retry.
4. Cập nhật từ form người dùng: so `version` trong request với bản ghi, lệch thì trả 409, **không** retry.
5. Key lock phải theo từng bản ghi (`product:{code}`), không lock cả bảng. Thêm resource mới vào `internal/domain/constants.go`.
6. Lease mặc định 30s và watchdog tự gia hạn khi đang giữ (≈ Redisson `leaseTime=-1`). Nếu pod mất quyền sở hữu (lease hết do Redis chậm/failover), lúc nhả lock sẽ log `[LOCK_LEASE_EXPIRED]` và không xoá lock của người khác.
7. `wait` ngắn (mặc định 3s) và trả 409 khi quá hạn. Không chờ vô hạn, tránh dồn goroutine/connection khi Redis chậm.
8. Không dùng Lua script cho Redis. Thao tác so-sánh-rồi-ghi dùng `rdb.Watch` + `tx.TxPipelined` (WATCH/MULTI/EXEC), lệnh đơn nguyên tử dùng `SET NX PX`, `INCR`, `ZADD XX`.

## 5. Chạy thử

Các request mẫu nằm ở cuối `api.http`; bộ kiểm thử trình duyệt `index.html` (nhóm "Optimistic & Distributed lock"). Endpoint burst trả về `consistent = true` khi `stockBefore - stockAfter == succeeded * quantity`.

```
POST /api/v1/lock/products/{code}/burst?strategy=OPTIMISTIC|DISTRIBUTED&concurrency=20&quantity=1
```
