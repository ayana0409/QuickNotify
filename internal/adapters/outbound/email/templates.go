package email

import (
	"bytes"
	"encoding/json"
	"fmt"
	"html/template"
	"net/url"
	"sort"
	"strings"

	"quicknotify/internal/core/domain"
)

// RenderedEmail holds both plain-text and optional HTML representations of an email.
type RenderedEmail struct {
	Text string
	HTML string
}

type passwordResetData struct {
	AppName          string
	FullName         string
	ResetURL         string
	ExpiresInMinutes int
}

var passwordResetHTMLTmpl = template.Must(template.New("password_reset").Parse(`<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Đặt lại mật khẩu {{.AppName}}</title>
</head>
<body style="margin:0;padding:0;background-color:#f4f6f8;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1f2937;">
  <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="padding:24px 12px;">
    <tr>
      <td align="center">
        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="max-width:560px;background-color:#ffffff;border-radius:10px;border:1px solid #e5e7eb;overflow:hidden;">
          <tr>
            <td style="padding:28px 32px 20px 32px;border-bottom:1px solid #f3f4f6;">
              <h1 style="margin:0;font-size:20px;line-height:28px;color:#111827;">{{.AppName}}</h1>
            </td>
          </tr>
          <tr>
            <td style="padding:24px 32px;">
              <p style="margin:0 0 16px 0;font-size:15px;line-height:24px;">Xin chào <strong>{{.FullName}}</strong>,</p>
              <p style="margin:0 0 24px 0;font-size:15px;line-height:24px;">Chúng tôi nhận được yêu cầu đặt lại mật khẩu cho tài khoản {{.AppName}} của bạn. Nhấn vào nút bên dưới để tiếp tục:</p>
              <table role="presentation" cellspacing="0" cellpadding="0" style="margin:0 0 24px 0;">
                <tr>
                  <td align="center" style="border-radius:6px;background-color:#2563eb;">
                    <a href="{{.ResetURL}}" target="_blank" rel="noopener noreferrer" style="display:inline-block;padding:12px 24px;font-size:15px;font-weight:600;color:#ffffff;text-decoration:none;">Đặt lại mật khẩu</a>
                  </td>
                </tr>
              </table>
              <p style="margin:0 0 12px 0;font-size:13px;line-height:20px;color:#4b5563;">Liên kết này sẽ hết hạn sau <strong>{{.ExpiresInMinutes}} phút</strong>.</p>
              <p style="margin:0 0 16px 0;font-size:13px;line-height:20px;color:#4b5563;">Nếu nút bấm không hoạt động, hãy sao chép và dán đường dẫn sau vào trình duyệt:<br /><span style="word-break:break-all;color:#2563eb;">{{.ResetURL}}</span></p>
              <p style="margin:0;font-size:13px;line-height:20px;color:#6b7280;">Nếu bạn không yêu cầu đặt lại mật khẩu, vui lòng bỏ qua email này.</p>
            </td>
          </tr>
        </table>
      </td>
    </tr>
  </table>
</body>
</html>`))

// validateResetURL ensures the password reset link is a valid http:// or https:// URL.
func validateResetURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: resetUrl is required for password_reset template", domain.ErrValidation)
	}

	parsed, err := url.ParseRequestURI(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: invalid resetUrl", domain.ErrValidation)
	}

	scheme := strings.ToLower(parsed.Scheme)
	if (scheme != "http" && scheme != "https") || parsed.Host == "" {
		return "", fmt.Errorf("%w: resetUrl must use http or https scheme with a valid host", domain.ErrValidation)
	}

	return trimmed, nil
}

// extractString returns a trimmed string value from data or defaultVal if missing/empty.
func extractString(data map[string]interface{}, key, defaultVal string) string {
	if data == nil {
		return defaultVal
	}
	if v, ok := data[key].(string); ok {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return defaultVal
}

// extractPositiveInt returns a positive integer from data (supporting int, int64, float64, json.Number) or defaultVal.
func extractPositiveInt(data map[string]interface{}, key string, defaultVal int) int {
	if data == nil {
		return defaultVal
	}
	raw, exists := data[key]
	if !exists || raw == nil {
		return defaultVal
	}

	switch v := raw.(type) {
	case int:
		if v > 0 {
			return v
		}
	case int64:
		if v > 0 {
			return int(v)
		}
	case float64:
		if v >= 1 {
			return int(v)
		}
	case json.Number:
		if n, err := v.Int64(); err == nil && n > 0 {
			return int(n)
		}
	}

	return defaultVal
}

// renderPasswordReset validates inputs and renders both HTML and plain-text bodies for password_reset.
func renderPasswordReset(data map[string]interface{}, defaultAppName string) (RenderedEmail, error) {
	rawURL := extractString(data, "resetUrl", "")
	resetURL, err := validateResetURL(rawURL)
	if err != nil {
		return RenderedEmail{}, err
	}

	appName := extractString(data, "appName", "")
	if appName == "" {
		appName = strings.TrimSpace(defaultAppName)
	}
	if appName == "" {
		appName = "QuickTest"
	}

	tplData := passwordResetData{
		AppName:          appName,
		FullName:         extractString(data, "fullName", "bạn"),
		ResetURL:         resetURL,
		ExpiresInMinutes: extractPositiveInt(data, "expiresInMinutes", 15),
	}

	var htmlBuf bytes.Buffer
	if err := passwordResetHTMLTmpl.Execute(&htmlBuf, tplData); err != nil {
		return RenderedEmail{}, fmt.Errorf("render password_reset html template: %w", err)
	}

	textBody := fmt.Sprintf(
		"Xin chào %s,\n\n"+
			"Chúng tôi nhận được yêu cầu đặt lại mật khẩu cho tài khoản %s của bạn.\n"+
			"Vui lòng mở đường dẫn sau để đặt lại mật khẩu (hết hạn sau %d phút):\n%s\n\n"+
			"Nếu bạn không yêu cầu đặt lại mật khẩu, vui lòng bỏ qua email này.\n",
		tplData.FullName,
		tplData.AppName,
		tplData.ExpiresInMinutes,
		tplData.ResetURL,
	)

	return RenderedEmail{
		Text: textBody,
		HTML: htmlBuf.String(),
	}, nil
}

// renderContent renders ContentInfo into plain-text and optional HTML email bodies using default fallback app name.
func renderContent(content domain.ContentInfo) (RenderedEmail, error) {
	return renderContentWithDefaultAppName(content, "")
}

// renderContentWithDefaultAppName renders ContentInfo with a project-specific fallback app name for templates.
func renderContentWithDefaultAppName(content domain.ContentInfo, defaultAppName string) (RenderedEmail, error) {
	switch content.Type {
	case "raw":
		if msg, ok := content.Data["message"].(string); ok {
			return RenderedEmail{Text: msg}, nil
		}

	case "template":
		switch content.TemplateID {
		case "password_reset":
			return renderPasswordReset(content.Data, defaultAppName)
		default:
			keys := make([]string, 0, len(content.Data))
			for k := range content.Data {
				keys = append(keys, k)
			}
			sort.Strings(keys)

			var sb strings.Builder
			sb.WriteString(fmt.Sprintf("Notification [Template: %s]\n\n", content.TemplateID))
			for _, k := range keys {
				sb.WriteString(fmt.Sprintf("- %s: %v\n", k, content.Data[k]))
			}
			return RenderedEmail{Text: sb.String()}, nil
		}
	}

	dataBytes, err := json.MarshalIndent(content.Data, "", "  ")
	if err != nil {
		return RenderedEmail{}, fmt.Errorf("%w: marshal content data: %v", domain.ErrValidation, err)
	}
	return RenderedEmail{Text: string(dataBytes)}, nil
}
