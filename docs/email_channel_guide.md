# Hướng Dẫn Sử Dụng Kênh Gửi Email Trên QuickNotify

Tài liệu này hướng dẫn cấu hình và tích hợp kênh gửi Email (`channels: ["email"]`) trên **QuickNotify**, bao gồm hỗ trợ **SMTP (Port 587 STARTTLS / Port 465 Implicit TLS)**, **Resend HTTP API**, **HTML Template bảo mật (`password_reset`)**, và **Multi-Tenant Email** cho nhiều dự án chạy song song.

---

## 1. Tổng Quan Tính Năng

- **Gửi đồng bộ (timeout 10 giây):** API `POST /api/v1/notify` chờ kết quả gửi thực tế và trả mã lỗi chính xác (`400` cho lỗi dữ liệu đầu vào, `502` cho lỗi kết nối SMTP/Resend).
- **Đa nhà cung cấp (Provider):** Hỗ trợ chuyển đổi linh hoạt giữa `smtp` và `resend` (tránh tình trạng nhà cung cấp cloud chặn cổng SMTP 25/465/587).
- **Multi-Tenant theo `project_id`:** Mỗi dự án có thể dùng tài khoản SMTP / Resend API Key, địa chỉ `From`, và tên thương hiệu (`default_app_name`) riêng qua `EMAIL_PROJECTS`.
- **Bảo mật tích hợp sẵn:**
  - Chống **CRLF / Null-byte Header Injection** ở `To`, `From`, `Subject`.
  - Mã hóa tiêu đề tiếng Việt UTF-8 theo chuẩn **RFC 2047** (`=?utf-8?b?...?=`) và gửi **RFC 5322 `multipart/alternative`** (`text/plain` + `text/html`).
  - Tự động escape **HTML/XSS Injection** qua `html/template` và kiểm tra chặt URL (`http://` / `https://`).
  - **Không bao giờ ghi `body` hoặc `resetUrl` ra log** ở mọi môi trường (kể cả khi `EMAIL_ENABLED=false`).

---

## 2. Cấu Hình Biến Môi Trường (`.env`)

Tham khảo mẫu cấu hình tại [`.env.example`](../.env.example).

### 2.1. Bảng tham số cấu hình

| Biến môi trường | Mặc định | Mô tả |
| :--- | :--- | :--- |
| `EMAIL_ENABLED` | `false` | `true`: gửi thư thật; `false`: chế độ giả lập (vẫn validate đầu vào, chỉ log metadata an toàn). Áp dụng chung cho cả `smtp` và `resend`. |
| `EMAIL_PROVIDER` | `smtp` | Chọn provider mặc định: `smtp` hoặc `resend`. |
| `EMAIL_FROM` | `no-reply@quicknotify.local` | Địa chỉ người gửi mặc định (hỗ trợ cả `user@domain.com` hoặc `"App Name <no-reply@domain.com>"`). |
| `EMAIL_HOST` | `localhost` | Địa chỉ SMTP server (bắt buộc khi `EMAIL_ENABLED=true` và `EMAIL_PROVIDER=smtp`). |
| `EMAIL_PORT` | `587` | Cổng SMTP: `587` dùng **STARTTLS**, `465` dùng **Implicit TLS (SMTPS)**. |
| `EMAIL_USERNAME` | `""` | Tên đăng nhập SMTP (để trống nếu relay không cần auth). |
| `EMAIL_PASSWORD` | `""` | Mật khẩu hoặc App Password SMTP. |
| `RESEND_API_KEY` | `""` | API Key của Resend (bắt buộc khi `EMAIL_ENABLED=true` và `EMAIL_PROVIDER=resend`). |
| `EMAIL_FALLBACK_TO_DEFAULT` | `true` | `true`: dự án chưa khai báo trong `EMAIL_PROJECTS` dùng cấu hình `EMAIL_*` mặc định; `false`: từ chối ngay với lỗi `400`. |
| `EMAIL_PROJECTS` | `""` | Mảng JSON cấu hình email riêng cho từng `project_id`. Trường nào bỏ trống sẽ tự kế thừa từ `EMAIL_*` mặc định. |

---

### 2.2. Các mẫu cấu hình phổ biến

#### Mẫu A: Môi trường Dev / Test Local (Mock)
```dotenv
EMAIL_ENABLED=false
EMAIL_PROVIDER=smtp
EMAIL_FROM=no-reply@quicknotify.local
```

#### Mẫu B: SMTP truyền thống (Port 587 STARTTLS hoặc Port 465 Implicit TLS)
```dotenv
EMAIL_ENABLED=true
EMAIL_PROVIDER=smtp
EMAIL_FROM="QuickTest <no-reply@quicktest.example.com>"
EMAIL_HOST=smtp.gmail.com
EMAIL_PORT=465
EMAIL_USERNAME=no-reply@quicktest.example.com
EMAIL_PASSWORD=your_app_password
```

#### Mẫu C: Resend HTTP API (Khuyên dùng cho Cloud/Production)
```dotenv
EMAIL_ENABLED=true
EMAIL_PROVIDER=resend
EMAIL_FROM="QuickTest <no-reply@quicktest.example.com>"
RESEND_API_KEY=re_your_api_key
```

#### Mẫu D: Multi-Tenant (`EMAIL_PROJECTS`) cho nhiều dự án chạy song song
```dotenv
# Cấu hình mặc định (fallback)
EMAIL_ENABLED=true
EMAIL_PROVIDER=smtp
EMAIL_FROM="QuickNotify <no-reply@quicknotify.example.com>"
EMAIL_HOST=smtp.example.com
EMAIL_PORT=587
EMAIL_USERNAME=default_user
EMAIL_PASSWORD=default_pass

# true: dự án ngoài danh sách dùng cấu hình mặc định | false: từ chối với HTTP 400
EMAIL_FALLBACK_TO_DEFAULT=true

EMAIL_PROJECTS='[
  {
    "project_id": "quicktest",
    "default_app_name": "QuickTest",
    "provider": "resend",
    "from": "QuickTest <no-reply@quicktest.example.com>",
    "resend_api_key": "re_quicktest_api_key"
  },
  {
    "project_id": "quickbite",
    "default_app_name": "QuickBite",
    "provider": "smtp",
    "from": "QuickBite <no-reply@quickbite.example.com>",
    "host": "smtp.gmail.com",
    "port": 465,
    "username": "no-reply@quickbite.example.com",
    "password": "quickbite_app_password"
  },
  {
    "project_id": "shorterlink",
    "default_app_name": "ShorterLink",
    "from": "ShorterLink <no-reply@shorterlink.example.com>"
  }
]'
```
> **Lưu ý kế thừa trong `EMAIL_PROJECTS`:**
> - Ví dụ với `shorterlink` ở trên: không khai báo `enabled`, `provider`, `host`, `port` nên tự kế thừa `EMAIL_ENABLED`, `EMAIL_PROVIDER`, `EMAIL_HOST`, `EMAIL_PORT` từ cấu hình mặc định.
> - Nếu muốn tắt riêng một dự án trong khi mặc định đang bật, đặt `"enabled": false` trực tiếp trong object của dự án đó.

---

## 3. Cách Gọi API Gửi Email (`POST /api/v1/notify`)

Yêu cầu bắt buộc header xác thực của project:
- `X-API-Key: <project_api_key>` (hoặc `Authorization: Bearer <project_api_key>`)
- `Content-Type: application/json`

### 3.1. Gửi email Đặt lại mật khẩu (`template_id: "password_reset"`)

Template `password_reset` tự động dựng cả bản **HTML** (nút CTA `"Đặt lại mật khẩu"`, link copy dự phòng) và bản **Plain Text** dự phòng.

**Các trường trong `content`:**
- `content.subject` *(tùy chọn)*: Tiêu đề email (hỗ trợ đầy đủ tiếng Việt có dấu). Nếu bỏ trống sẽ đọc `content.data.subject`, nếu vẫn trống dùng `"QuickNotify Notification"`.
- `content.data.resetUrl` *(bắt buộc)*: Đường dẫn đặt lại mật khẩu, **bắt buộc** bắt đầu bằng `http://` hoặc `https://` và có host hợp lệ.
- `content.data.fullName` *(tùy chọn)*: Tên người nhận (mặc định `"bạn"`). Tự động escape HTML chống XSS.
- `content.data.expiresInMinutes` *(tùy chọn)*: Thời gian hết hạn tính bằng phút (mặc định `15`).
- `content.data.appName` *(tùy chọn)*: Tên ứng dụng hiển thị trong email. Thứ tự ưu tiên: `content.data.appName` → `default_app_name` của project trong `EMAIL_PROJECTS` → `"QuickTest"`.

**Ví dụ `curl`:**
```bash
curl -X POST http://localhost:8080/api/v1/notify \
  -H "Content-Type: application/json" \
  -H "X-API-Key: your_project_api_key" \
  -d '{
    "event_id": "evt_pwd_reset_123456",
    "project_id": "quicktest",
    "scope": "user",
    "priority": "high",
    "channels": ["email"],
    "target": {
      "email": "user@example.com"
    },
    "content": {
      "type": "template",
      "template_id": "password_reset",
      "subject": "Đặt lại mật khẩu tài khoản QuickTest",
      "data": {
        "fullName": "Nguyễn Văn A",
        "resetUrl": "https://quicktest.example.com/reset-password?token=opaque-token",
        "expiresInMinutes": 15
      }
    }
  }'
```

### 3.2. Gửi email văn bản thuần (`type: "raw"`)
```json
{
  "event_id": "evt_raw_001",
  "project_id": "quicktest",
  "scope": "user",
  "channels": ["email"],
  "target": {
    "email": "user@example.com"
  },
  "content": {
    "type": "raw",
    "subject": "Thông báo hệ thống",
    "data": {
      "message": "Tài khoản của bạn vừa được kích hoạt thành công."
    }
  }
}
```

### 3.3. Gửi template khác chưa đăng ký & Đa kênh (`websocket` + `email`)
- Nếu truyền `content.type = "template"` với `template_id` chưa đăng ký, QuickNotify tự động fallback sang format danh sách key-value plain text (sắp xếp key theo alphabet).
- Nếu truyền `"channels": ["websocket", "email"]`, QuickNotify sẽ đẩy cả WebSocket lẫn Email. Nếu Email lỗi, WebSocket vẫn được thực thi trước khi API trả lỗi về caller.

---

## 4. Mã Phản Hồi HTTP & Xử Lý Lỗi

| HTTP Status | Nguyên nhân | Cách xử lý phía Caller |
| :--- | :--- | :--- |
| `200 OK` | Gửi thành công (hoặc mô phỏng thành công khi `EMAIL_ENABLED=false`). | Hoàn tất luồng. |
| `400 Bad Request` | Lỗi dữ liệu đầu vào (`ErrValidation`): thiếu `event_id`/`project_id`, `target.email` rỗng/sai định dạng/chứa `\r\n\0`, thiếu hoặc sai scheme `resetUrl`, hoặc `project_id` chưa cấu hình khi `EMAIL_FALLBACK_TO_DEFAULT=false`. | Kiểm tra lại payload hoặc cấu hình `EMAIL_PROJECTS`, **không retry** với cùng payload lỗi. |
| `401` / `403` | Thiếu/sai `X-API-Key` hoặc vi phạm Anti-Spoofing / Scope Guard. | Kiểm tra `PROJECT_CREDENTIALS` và API Key. |
| `502 Bad Gateway` | Lỗi giao vận phía SMTP server hoặc Resend API (`ErrDeliveryFailed`): timeout 10s, sai thông tin đăng nhập SMTP/Resend, HTTP 4xx/5xx từ Resend. | Có thể retry theo chính sách backoff hoặc kiểm tra trạng thái provider. |

### Quy tắc Fail-Fast lúc khởi động
QuickNotify sẽ từ chối khởi động ngay (`app.New` trả lỗi) nếu phát hiện cấu hình sai:
- `EMAIL_PROVIDER` không thuộc `smtp` hoặc `resend`.
- `EMAIL_ENABLED=true` nhưng `EMAIL_FROM` sai cú pháp, thiếu `EMAIL_HOST` (khi dùng `smtp`), hoặc thiếu `RESEND_API_KEY` (khi dùng `resend`).
- `EMAIL_PROJECTS` sai định dạng JSON, có `project_id` rỗng, trùng `project_id` (không phân biệt hoa/thường), hoặc cấu hình của bất kỳ dự án nào không hợp lệ.

---

## 5. Kiểm Thử Nhanh

Chạy bộ unit test chuyên biệt cho kênh Email:
```powershell
go test -v ./internal/adapters/outbound/email/...
```
