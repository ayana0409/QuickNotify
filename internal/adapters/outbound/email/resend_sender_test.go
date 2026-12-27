package email

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"quicknotify/internal/core/domain"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestResendSender_Success(t *testing.T) {
	var capturedAuth string
	var capturedPath string
	var capturedMethod string
	var capturedPayload resendEmailRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedMethod = r.Method
		capturedPath = r.URL.Path
		capturedAuth = r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&capturedPayload); err != nil {
			t.Fatalf("decode request body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"email_123"}`))
	}))
	defer srv.Close()

	sender := newResendSenderWithBaseURL(Config{
		Provider:     ProviderResend,
		From:         "QuickTest <no-reply@quicktest.example.com>",
		ResendAPIKey: "re_test_key_123",
		Enabled:      true,
	}, zap.NewNop(), srv.URL)

	ctx := domain.WithEventID(context.Background(), "evt_resend_ok")
	err := sender.SendEmail(ctx,
		domain.TargetInfo{Email: "user@example.com"},
		domain.ContentInfo{
			Type:       "template",
			TemplateID: "password_reset",
			Subject:    "Đặt lại mật khẩu tài khoản QuickTest",
			Data: map[string]interface{}{
				"fullName": "<script>alert(1)</script>",
				"resetUrl": "https://quicktest.example.com/reset-password?token=tok_resend",
			},
		},
	)
	if err != nil {
		t.Fatalf("expected nil error from ResendSender, got: %v", err)
	}

	if capturedMethod != http.MethodPost || capturedPath != "/emails" {
		t.Fatalf("expected POST /emails, got %s %s", capturedMethod, capturedPath)
	}
	if capturedAuth != "Bearer re_test_key_123" {
		t.Fatalf("unexpected Authorization header: %q", capturedAuth)
	}
	if capturedPayload.From != `"QuickTest" <no-reply@quicktest.example.com>` {
		t.Fatalf("unexpected from field: %q", capturedPayload.From)
	}
	if len(capturedPayload.To) != 1 || capturedPayload.To[0] != "user@example.com" {
		t.Fatalf("unexpected to field: %+v", capturedPayload.To)
	}
	if capturedPayload.Subject != "Đặt lại mật khẩu tài khoản QuickTest" {
		t.Fatalf("unexpected UTF-8 subject: %q", capturedPayload.Subject)
	}
	if !strings.Contains(capturedPayload.HTML, "&lt;script&gt;alert(1)&lt;/script&gt;") {
		t.Fatalf("expected XSS-escaped HTML body, got:\n%s", capturedPayload.HTML)
	}
	if !strings.Contains(capturedPayload.Text, "https://quicktest.example.com/reset-password?token=tok_resend") {
		t.Fatalf("expected resetUrl in text body")
	}
}

func TestResendSender_Non2xxReturnsDeliveryFailed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"message":"invalid domain"}`))
	}))
	defer srv.Close()

	sender := newResendSenderWithBaseURL(Config{
		Provider:     ProviderResend,
		From:         "no-reply@quicktest.example.com",
		ResendAPIKey: "re_test_key",
		Enabled:      true,
	}, zap.NewNop(), srv.URL)

	err := sender.SendEmail(context.Background(),
		domain.TargetInfo{Email: "user@example.com"},
		domain.ContentInfo{Type: "raw", Data: map[string]interface{}{"message": "hello"}},
	)
	if !errors.Is(err, domain.ErrDeliveryFailed) {
		t.Fatalf("expected ErrDeliveryFailed on HTTP 422, got: %v", err)
	}
}

func TestResendSender_ValidationAndDisabledSafeLogging(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	logger := zap.New(core)

	sender := NewResendSender(Config{
		Provider: ProviderResend,
		From:     "no-reply@quicktest.example.com",
		Enabled:  false,
	}, logger)

	// 1. Validation still enforced when disabled
	err := sender.SendEmail(context.Background(),
		domain.TargetInfo{Email: "user@example.com\r\nBcc: evil@example.com"},
		domain.ContentInfo{Type: "raw", Data: map[string]interface{}{"message": "hi"}},
	)
	if !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("expected ErrValidation for CRLF in target email, got: %v", err)
	}

	// 2. Disabled mode logs only safe metadata
	secretToken := "secret_resend_tok_456"
	ctx := domain.WithEventID(context.Background(), "evt_resend_disabled")
	err = sender.SendEmail(ctx,
		domain.TargetInfo{Email: "user@example.com"},
		domain.ContentInfo{
			Type:       "template",
			TemplateID: "password_reset",
			Subject:    "Reset",
			Data: map[string]interface{}{
				"resetUrl": "https://quicktest.example.com/reset?token=" + secretToken,
			},
		},
	)
	if err != nil {
		t.Fatalf("expected nil error in disabled mode, got: %v", err)
	}

	entries := logs.All()
	if len(entries) != 1 {
		t.Fatalf("expected 1 log entry, got %d", len(entries))
	}
	ctxMap := entries[0].ContextMap()
	if ctxMap["provider"] != ProviderResend || ctxMap["event_id"] != "evt_resend_disabled" {
		t.Fatalf("unexpected metadata: %+v", ctxMap)
	}
	for _, field := range entries[0].Context {
		if strings.Contains(field.String, secretToken) {
			t.Fatalf("sensitive token leaked in log field %q", field.Key)
		}
	}
}

func TestNewSender_ProviderSelectionAndFailFast(t *testing.T) {
	logger := zap.NewNop()

	// 1. Default empty provider -> SMTPSender
	s1, err := NewSender(Config{Enabled: false}, logger)
	if err != nil {
		t.Fatalf("expected nil error for default disabled smtp, got: %v", err)
	}
	if _, ok := s1.(*SMTPSender); !ok {
		t.Fatalf("expected *SMTPSender, got %T", s1)
	}

	// 2. Explicit resend provider -> ResendSender
	s2, err := NewSender(Config{Provider: "resend", Enabled: false}, logger)
	if err != nil {
		t.Fatalf("expected nil error for disabled resend, got: %v", err)
	}
	if _, ok := s2.(*ResendSender); !ok {
		t.Fatalf("expected *ResendSender, got %T", s2)
	}

	// 3. Unsupported provider -> fail-fast
	if _, err := NewSender(Config{Provider: "mailgun"}, logger); err == nil {
		t.Fatalf("expected error for unsupported provider")
	}

	// 4. Enabled SMTP without Host -> fail-fast
	if _, err := NewSender(Config{
		Provider: "smtp",
		From:     "no-reply@quicktest.example.com",
		Enabled:  true,
	}, logger); err == nil {
		t.Fatalf("expected fail-fast error when EMAIL_HOST is missing")
	}

	// 5. Enabled Resend without API key -> fail-fast
	if _, err := NewSender(Config{
		Provider: "resend",
		From:     "no-reply@quicktest.example.com",
		Enabled:  true,
	}, logger); err == nil {
		t.Fatalf("expected fail-fast error when RESEND_API_KEY is missing")
	}

	// 6. Enabled with invalid EMAIL_FROM -> fail-fast
	if _, err := NewSender(Config{
		Provider:     "resend",
		From:         "invalid-email",
		ResendAPIKey: "re_123",
		Enabled:      true,
	}, logger); err == nil {
		t.Fatalf("expected fail-fast error when EMAIL_FROM is invalid")
	}
}
