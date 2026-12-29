package email

import (
	"errors"
	"mime"
	"strings"
	"testing"

	"quicknotify/internal/core/domain"
)

func TestValidateEmailAddress(t *testing.T) {
	invalidCases := []struct {
		name string
		addr string
	}{
		{"empty", ""},
		{"whitespace_only", "   "},
		{"crlf_bcc_injection", "user@example.com\r\nBcc: attacker@example.com"},
		{"lf_injection", "user@example.com\nSubject: Hijacked"},
		{"nul_injection", "user@example.com\x00"},
		{"invalid_format", "not-an-email"},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := validateEmailAddress(tc.addr)
			if !errors.Is(err, domain.ErrValidation) {
				t.Fatalf("expected ErrValidation for %q, got: %v", tc.addr, err)
			}
		})
	}

	validPlain, err := validateEmailAddress("user@example.com")
	if err != nil || validPlain.Address != "user@example.com" {
		t.Fatalf("expected valid plain email, got %+v, err=%v", validPlain, err)
	}

	validNamed, err := validateEmailAddress("QuickTest <no-reply@quicktest.com>")
	if err != nil || validNamed.Address != "no-reply@quicktest.com" {
		t.Fatalf("expected valid named email, got %+v, err=%v", validNamed, err)
	}
}

func TestResolveAndEncodeSubject(t *testing.T) {
	// Priority: Content.Subject > Data["subject"] > default
	c1 := domain.ContentInfo{
		Subject: "Tiêu đề chính\r\nBcc: attacker@example.com",
		Data:    map[string]interface{}{"subject": "Tiêu đề phụ"},
	}
	resolved := resolveSubject(c1)
	if strings.ContainsAny(resolved, "\r\n\x00") {
		t.Fatalf("expected CRLF to be stripped, got: %q", resolved)
	}
	if !strings.HasPrefix(resolved, "Tiêu đề chính") {
		t.Fatalf("expected Content.Subject to take priority, got: %q", resolved)
	}

	c2 := domain.ContentInfo{
		Data: map[string]interface{}{"subject": "Từ Data"},
	}
	if got := resolveSubject(c2); got != "Từ Data" {
		t.Fatalf("expected fallback to Data[\"subject\"], got: %q", got)
	}

	c3 := domain.ContentInfo{}
	if got := resolveSubject(c3); got != defaultEmailSubject {
		t.Fatalf("expected default subject %q, got: %q", defaultEmailSubject, got)
	}

	// RFC 2047 UTF-8 encoding
	vnSubject := "Đặt lại mật khẩu tài khoản QuickTest"
	encoded := encodeSubjectRFC2047(vnSubject)
	if !strings.HasPrefix(encoded, "=?utf-8?b?") || !strings.HasSuffix(encoded, "?=") {
		t.Fatalf("expected RFC 2047 Base64 encoded subject, got: %q", encoded)
	}

	dec := new(mime.WordDecoder)
	decoded, err := dec.DecodeHeader(encoded)
	if err != nil || decoded != vnSubject {
		t.Fatalf("expected decoded subject %q, got %q (err=%v)", vnSubject, decoded, err)
	}
}

func TestBuildMIMEMessage(t *testing.T) {
	// 1. Multipart/alternative message
	msgBytes, err := buildMIMEMessage(
		"no-reply@quicknotify.example.com",
		"user@example.com",
		"Đặt lại mật khẩu",
		"Plain text body",
		"<p>HTML body</p>",
	)
	if err != nil {
		t.Fatalf("unexpected error building multipart MIME: %v", err)
	}
	msg := string(msgBytes)
	for _, expected := range []string{
		"From: no-reply@quicknotify.example.com\r\n",
		"To: user@example.com\r\n",
		"Subject: =?utf-8?b?",
		"Date: ",
		"MIME-Version: 1.0\r\n",
		"Content-Type: multipart/alternative;",
		"Content-Type: text/plain; charset=UTF-8",
		"Content-Type: text/html; charset=UTF-8",
		"Plain text body",
		"<p>HTML body</p>",
	} {
		if !strings.Contains(msg, expected) {
			t.Fatalf("expected MIME message to contain %q, got:\n%s", expected, msg)
		}
	}

	// 2. Plain text only message
	plainBytes, err := buildMIMEMessage(
		"no-reply@quicknotify.example.com",
		"user@example.com",
		"Simple Subject",
		"Only text",
		"",
	)
	if err != nil {
		t.Fatalf("unexpected error building plain MIME: %v", err)
	}
	plainMsg := string(plainBytes)
	if !strings.Contains(plainMsg, "Content-Type: text/plain; charset=UTF-8\r\n\r\nOnly text") {
		t.Fatalf("expected plain text MIME body, got:\n%s", plainMsg)
	}
	if strings.Contains(plainMsg, "multipart/alternative") {
		t.Fatalf("did not expect multipart/alternative for plain-text-only email")
	}
}

func TestRenderContent_PasswordResetSecurityAndDefaults(t *testing.T) {
	// 1. HTML/XSS Injection in fullName must be escaped
	rendered, err := renderContent(domain.ContentInfo{
		Type:       "template",
		TemplateID: "password_reset",
		Data: map[string]interface{}{
			"fullName":         `<script>alert(1)</script>`,
			"resetUrl":         "https://quicktest.example.com/reset-password?token=abc123",
			"expiresInMinutes": float64(20),
			"appName":          "QuickTest Pro",
		},
	})
	if err != nil {
		t.Fatalf("unexpected error rendering password_reset: %v", err)
	}
	if strings.Contains(rendered.HTML, "<script>alert(1)</script>") {
		t.Fatalf("expected script tag to be escaped in HTML body")
	}
	if !strings.Contains(rendered.HTML, "&lt;script&gt;alert(1)&lt;/script&gt;") {
		t.Fatalf("expected HTML-escaped fullName, got:\n%s", rendered.HTML)
	}
	if !strings.Contains(rendered.HTML, "QuickTest Pro") || !strings.Contains(rendered.HTML, "20 phút") {
		t.Fatalf("expected custom appName and expiresInMinutes in HTML body")
	}
	if !strings.Contains(rendered.Text, "https://quicktest.example.com/reset-password?token=abc123") {
		t.Fatalf("expected resetUrl in plain text fallback")
	}

	// 2. Defaults when fullName, appName, expiresInMinutes are omitted
	defaultsRendered, err := renderContent(domain.ContentInfo{
		Type:       "template",
		TemplateID: "password_reset",
		Data: map[string]interface{}{
			"resetUrl": "http://localhost:3000/reset?token=xyz",
		},
	})
	if err != nil {
		t.Fatalf("unexpected error with defaults: %v", err)
	}
	if !strings.Contains(defaultsRendered.HTML, "QuickTest") ||
		!strings.Contains(defaultsRendered.HTML, "bạn") ||
		!strings.Contains(defaultsRendered.HTML, "15 phút") {
		t.Fatalf("expected default appName/fullName/expiresInMinutes, got:\n%s", defaultsRendered.HTML)
	}

	// 3. Invalid resetUrl schemes/missing must return ErrValidation
	badURLs := []string{"", "javascript:alert(1)", "ftp://example.com/file", "/relative/path"}
	for _, bad := range badURLs {
		_, err := renderContent(domain.ContentInfo{
			Type:       "template",
			TemplateID: "password_reset",
			Data: map[string]interface{}{
				"resetUrl": bad,
			},
		})
		if !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("expected ErrValidation for resetUrl %q, got: %v", bad, err)
		}
	}

	// 4. Unknown template falls back to sorted key-value plain text
	unknownRendered, err := renderContent(domain.ContentInfo{
		Type:       "template",
		TemplateID: "custom_unknown",
		Data: map[string]interface{}{
			"zebra": "last",
			"alpha": "first",
		},
	})
	if err != nil {
		t.Fatalf("unexpected error for unknown template: %v", err)
	}
	if unknownRendered.HTML != "" {
		t.Fatalf("expected empty HTML for unknown template fallback")
	}
	alphaIdx := strings.Index(unknownRendered.Text, "- alpha: first")
	zebraIdx := strings.Index(unknownRendered.Text, "- zebra: last")
	if alphaIdx == -1 || zebraIdx == -1 || alphaIdx > zebraIdx {
		t.Fatalf("expected sorted key-value fallback, got:\n%s", unknownRendered.Text)
	}

	// 5. Raw content type
	rawRendered, err := renderContent(domain.ContentInfo{
		Type: "raw",
		Data: map[string]interface{}{"message": "Hello raw"},
	})
	if err != nil || rawRendered.Text != "Hello raw" || rawRendered.HTML != "" {
		t.Fatalf("unexpected raw render result: %+v, err=%v", rawRendered, err)
	}
}
