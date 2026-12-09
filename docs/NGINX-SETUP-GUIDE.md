# Hướng dẫn setup Nginx (edge proxy gọi thẳng vào app)

Stack tham chiếu: Nginx `1.28.0-alpine`, Docker Compose. Không dùng API gateway riêng.

---

## 1. Vai trò của Nginx

| Việc | Ở đâu |
|---|---|
| TLS termination, HTTP/2, redirect 80→443 | Nginx |
| Security headers, `client_max_body_size 10m` | Nginx |
| Sinh `X-Request-ID` sớm nhất, access log JSON | Nginx (`map $http_x_request_id $req_id`) |
| Routing `/template/*` → app, bỏ prefix `/template` | Nginx (`location /template/` + `proxy_pass http://app/`) |
| CORS (preflight `OPTIONS` trả 204, `Access-Control-Allow-*`) | Nginx |
| Rate limit theo IP: 10 req/s, burst 50, vượt → `429` | Nginx (`limit_req_zone per_ip`) |
| Path ngoài `/template` → `404 {"message":"no route matched"}` | Nginx |
| Ghi `X-Request-ID` vào context/log và trả lại trong response | App (`middleware.RequestID`) |

Khi cần auth theo consumer (key-auth/JWT), rate limit theo consumer hoặc nhiều service phía sau, cân nhắc lại một API gateway; với một service thì Nginx là đủ.

## 2. Luồng request

```
Client ──► Nginx :80 ──► app :8080
           │              │
           │ X-Request-ID │ middleware.RequestID → context → logrus
           │ (sinh nếu    │ trả lại X-Request-ID trong response
           │  thiếu)      │
```

Cùng một `request_id` xuất hiện trong access log Nginx, header response và log app.

## 3. Các file trong repo

| Đường dẫn | Nội dung |
|---|---|
| `docker-compose.yml` | Service `nginx` (phụ thuộc `app`) |
| `nginx/nginx.conf` | Cấu hình chung: worker, log JSON, gzip, map request id / websocket / CORS origin, `limit_req_zone` |
| `nginx/conf.d/default.conf` | Upstream `app`, server block `:80` (`/template/` proxy + CORS + rate limit, `/nginx-health`, 404 cho path khác), server block `:8081` (`/nginx-status`, không publish) |

Điểm đáng chú ý trong config:

- `map $http_x_request_id $req_id` — giữ id client gửi lên, thiếu thì dùng `$request_id` của Nginx.
- `upstream app { keepalive 64; }` + `proxy_http_version 1.1` — tái sử dụng kết nối Nginx→app. Header `Connection` phải rỗng khi không phải WebSocket — đã xử lý bằng `map $http_upgrade $connection_upgrade`.
- `proxy_pass http://app/;` có dấu `/` cuối nên `/template/api/v1/x` → app nhận `/api/v1/x`.
- `add_header` trong `location` **không** kế thừa header khai báo ở `server`, nên security headers và CORS headers được khai báo cùng nhau trong `location /template/`.
- `map $http_origin $cors_origin` — trả lại đúng `Origin` của request (kể cả `null` khi mở file HTML trực tiếp), không có `Origin` thì `*`. Muốn giới hạn domain thì đổi map này sang danh sách cho phép.
- `proxy_next_upstream error timeout` — mặc định Nginx **không** retry POST/PATCH/LOCK (non-idempotent), giữ nguyên hành vi đó.

## 4. Chạy local

```bash
make up   # = docker compose --profile app up -d --build (app + nginx + hạ tầng)

curl -i http://localhost/template/api/v1/thread
curl -i http://localhost/nginx-health

# Validate & reload config không downtime
docker compose --profile app exec nginx nginx -t
docker compose --profile app exec nginx nginx -s reload
```

Request mẫu đi qua Nginx nằm ở đầu `api.http` (biến `{{gateway}}`); các request còn lại gọi thẳng app.

Port 80 bị chiếm → đặt `NGINX_HTTP_PORT=8088` rồi chạy lại lệnh trên.

Nginx thuộc profile `app` giống service `app`, nên `make infra-up` không khởi động Nginx.

## 5. Mở rộng

### 5.1. HTTPS

```nginx
server {
    listen 80;
    server_name api.example.com;
    return 301 https://$host$request_uri;
}

server {
    listen 443 ssl;
    http2 on;
    server_name api.example.com;

    ssl_certificate     /etc/nginx/certs/fullchain.pem;
    ssl_certificate_key /etc/nginx/certs/privkey.pem;
    ssl_protocols TLSv1.2 TLSv1.3;
    ssl_session_cache shared:SSL:10m;

    add_header Strict-Transport-Security "max-age=31536000; includeSubDomains" always;

    # ...các location giống default.conf
}
```

Compose: mount `./nginx/certs:/etc/nginx/certs:ro` và map thêm port `443:443`. Local dùng `mkcert` để có cert tin cậy.

### 5.2. Frontend SPA cùng domain

```nginx
location / {
    root /usr/share/nginx/html;
    try_files $uri $uri/ /index.html;
}

location ~* \.(js|css|png|svg|woff2)$ {
    root /usr/share/nginx/html;
    expires 30d;
    add_header Cache-Control "public, immutable";
}
```

Frontend gọi `/template/api/...` cùng domain nên không cần CORS.

### 5.3. Rate limit

Đang dùng `rate=10r/s` + `burst=50 nodelay` theo IP (`$binary_remote_addr`). Mỗi pod Nginx đếm riêng; chạy nhiều Nginx sau LB thì ngưỡng thực tế nhân theo số pod. Thêm giới hạn số kết nối nếu cần:

```nginx
limit_conn_zone $binary_remote_addr zone=conn_ip:10m;
limit_conn conn_ip 50;
```

### 5.4. Metrics

`/nginx-status` (stub_status) nằm ở port nội bộ `8081`, không map ra host. Không dùng `allow/deny` theo dải IP private trên port 80 vì Docker Desktop NAT request từ host thành IP của bridge network (vd. `192.168.x.1`) → lọt qua allow. Dùng `nginx/nginx-prometheus-exporter` với `--nginx.scrape-uri=http://nginx:8081/nginx-status`.

## 6. Production / Kubernetes

- **Chỉ public Nginx** (80/443). Bỏ `ports` của `app` (8080) để app chỉ nhận traffic trong network nội bộ.
- Đổi `map $http_origin $cors_origin` sang danh sách domain được phép thay vì trả lại mọi origin.
- **Trên k8s thường không cần lớp Nginx riêng**: Cloud LB (TLS) → Ingress/Gateway API là đủ. Lưu ý project **`ingress-nginx` (kubernetes/ingress-nginx) đã ngừng phát triển** từ tháng 3/2026 (không còn bản vá bảo mật) → không chọn nó làm ingress mới; dùng một implementation của Gateway API.
- Giữ lớp Nginx khi: chạy trên VM/bare-metal, cần phục vụ static/SPA cùng domain, hoặc cần TLS termination mà không có cloud LB.

## 7. Troubleshooting

| Triệu chứng | Nguyên nhân thường gặp |
|---|---|
| Nginx không start: `host not found in upstream "app:8080"` | App chưa được tạo / khác network |
| `502 Bad Gateway` | App down hoặc đang khởi động |
| `429 Too Many Requests` | Vượt `limit_req` (10 req/s, burst 50) |
| Trình duyệt báo lỗi CORS | Đang gọi thẳng app :8080; hãy gọi qua `http://localhost/template/` |
| `413 Request Entity Too Large` | Vượt `client_max_body_size` |
| `504 Gateway Time-out` | Tăng `proxy_read_timeout` |
| Sửa config không ăn | Quên `nginx -s reload`; hoặc file mount sai đường dẫn |

Log: `docker compose logs -f nginx` (access log dạng JSON trên stdout).
