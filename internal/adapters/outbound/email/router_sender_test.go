package email

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"quicknotify/internal/core/domain"

	"go.uber.org/zap"
)

func boolPtr(v bool) *bool { return &v }
func intPtr(v int) *int    { return &v }

func TestRouterSender_MultiProjectRoutingAndInheritance(t *testing.T) {
	// 1. Mock Resend HTTP server for "quicktest"
	var resendReq resendEmailRequest
	resendSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&resendReq)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"resend_msg_1"}`))
	}))
	defer resendSrv.Close()

	// 2. Mock TCP SMTP server for "quickbite"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen error: %v", err)
	}
	defer ln.Close()

	smtpWireCh := make(chan string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
		writeLine := func(line string) {
			_, _ = rw.WriteString(line + "\r\n")
			_ = rw.Flush()
		}
		writeLine("220 localhost ESMTP Mock")
		var dataBuf strings.Builder
		inData := false
		for {
			line, err := rw.ReadString('\n')
			if err != nil {
				return
			}
			if inData {
				if line == ".\r\n" || line == ".\n" {
					inData = false
					writeLine("250 OK")
					smtpWireCh <- dataBuf.String()
					continue
				}
				dataBuf.WriteString(line)
				continue
			}
			upper := strings.ToUpper(strings.TrimSpace(line))
			switch {
			case strings.HasPrefix(upper, "EHLO"), strings.HasPrefix(upper, "HELO"):
				writeLine("250-localhost")
				writeLine("250 OK")
			case upper == "DATA":
				writeLine("354 Start mail input")
				inData = true
			case upper == "QUIT":
				writeLine("221 Bye")
				return
			default:
				writeLine("250 OK")
			}
		}
	}()

	smtpHost, smtpPortStr, _ := net.SplitHostPort(ln.Addr().String())
	smtpPort, _ := strconv.Atoi(smtpPortStr)

	logger := zap.NewNop()
	defaultCfg := Config{
		Enabled:  false,
		Provider: ProviderSMTP,
		From:     "Default <no-reply@quicknotify.example.com>",
		Host:     "localhost",
		Port:     587,
	}

	routerIface, err := NewRouterSender(MultiTenantConfig{
		Default:           defaultCfg,
		FallbackToDefault: true,
		Projects: []ProjectConfig{
			{
				ProjectID:      "QuickTest",
				DefaultAppName: "QuickTest",
				Enabled:        boolPtr(true),
				Provider:       ProviderResend,
				From:           "QuickTest <no-reply@quicktest.example.com>",
				ResendAPIKey:   "re_quicktest_key",
			},
			{
				ProjectID:      "quickbite",
				DefaultAppName: "QuickBite",
				Enabled:        boolPtr(true),
				Provider:       ProviderSMTP,
				From:           "QuickBite <no-reply@quickbite.example.com>",
				Host:           smtpHost,
				Port:           intPtr(smtpPort),
			},
			{
				ProjectID:      "shorterlink",
				DefaultAppName: "ShorterLink",
				From:           "ShorterLink <no-reply@shorterlink.example.com>",
				// Inherits Enabled=false and Provider=smtp from Default
			},
		},
	}, logger)
	if err != nil {
		t.Fatalf("NewRouterSender error: %v", err)
	}

	// Point quicktest's ResendSender to our httptest server
	router := routerIface.(*RouterSender)
	qtCfg := mergeProjectConfig(defaultCfg, ProjectConfig{
		ProjectID:      "QuickTest",
		DefaultAppName: "QuickTest",
		Enabled:        boolPtr(true),
		Provider:       ProviderResend,
		From:           "QuickTest <no-reply@quicktest.example.com>",
		ResendAPIKey:   "re_quicktest_key",
	})
	router.projectSenders["quicktest"] = newResendSenderWithBaseURL(qtCfg, logger, resendSrv.URL)

	// Send to QuickTest (case-insensitive routing) -> goes to Resend
	ctxQT := domain.WithProjectID(domain.WithEventID(context.Background(), "evt_qt"), "quicktest")
	if err := router.SendEmail(ctxQT,
		domain.TargetInfo{Email: "alice@example.com"},
		domain.ContentInfo{
			Type:       "template",
			TemplateID: "password_reset",
			Subject:    "Reset QuickTest",
			Data:       map[string]interface{}{"resetUrl": "https://quicktest.example.com/reset?t=1"},
		},
	); err != nil {
		t.Fatalf("quicktest SendEmail failed: %v", err)
	}
	if resendReq.From != `"QuickTest" <no-reply@quicktest.example.com>` || !strings.Contains(resendReq.HTML, "QuickTest") {
		t.Fatalf("unexpected Resend payload for quicktest: %+v", resendReq)
	}

	// Send to QuickBite -> goes to SMTP with DefaultAppName="QuickBite"
	ctxQB := domain.WithProjectID(domain.WithEventID(context.Background(), "evt_qb"), "quickbite")
	if err := router.SendEmail(ctxQB,
		domain.TargetInfo{Email: "bob@example.com"},
		domain.ContentInfo{
			Type:       "template",
			TemplateID: "password_reset",
			Subject:    "Reset QuickBite",
			Data:       map[string]interface{}{"resetUrl": "https://quickbite.example.com/reset?t=2"},
		},
	); err != nil {
		t.Fatalf("quickbite SendEmail failed: %v", err)
	}
	wireMsg := <-smtpWireCh
	if !strings.Contains(wireMsg, "QuickBite") {
		t.Fatalf("expected QuickBite branding in SMTP message, got:\n%s", wireMsg)
	}

	// Send to ShorterLink (inherited Enabled=false) -> succeeds in mock mode
	ctxSL := domain.WithProjectID(context.Background(), "shorterlink")
	if err := router.SendEmail(ctxSL,
		domain.TargetInfo{Email: "carol@example.com"},
		domain.ContentInfo{Type: "raw", Data: map[string]interface{}{"message": "hi"}},
	); err != nil {
		t.Fatalf("shorterlink SendEmail failed: %v", err)
	}

	// Send to unlisted project with FallbackToDefault=true -> succeeds via defaultSender
	ctxOther := domain.WithProjectID(context.Background(), "unlisted_proj")
	if err := router.SendEmail(ctxOther,
		domain.TargetInfo{Email: "dave@example.com"},
		domain.ContentInfo{Type: "raw", Data: map[string]interface{}{"message": "hi"}},
	); err != nil {
		t.Fatalf("fallback SendEmail failed: %v", err)
	}
}

func TestRouterSender_AppNamePriority(t *testing.T) {
	// Data["appName"] > DefaultAppName > "QuickTest"
	r1, err := renderContentWithDefaultAppName(domain.ContentInfo{
		Type:       "template",
		TemplateID: "password_reset",
		Data: map[string]interface{}{
			"appName":  "ExplicitApp",
			"resetUrl": "https://example.com/reset",
		},
	}, "ProjectDefaultApp")
	if err != nil || !strings.Contains(r1.HTML, "ExplicitApp") {
		t.Fatalf("expected ExplicitApp to win over defaultAppName, err=%v", err)
	}

	r2, err := renderContentWithDefaultAppName(domain.ContentInfo{
		Type:       "template",
		TemplateID: "password_reset",
		Data:       map[string]interface{}{"resetUrl": "https://example.com/reset"},
	}, "ProjectDefaultApp")
	if err != nil || !strings.Contains(r2.HTML, "ProjectDefaultApp") {
		t.Fatalf("expected ProjectDefaultApp fallback, err=%v", err)
	}

	r3, err := renderContentWithDefaultAppName(domain.ContentInfo{
		Type:       "template",
		TemplateID: "password_reset",
		Data:       map[string]interface{}{"resetUrl": "https://example.com/reset"},
	}, "")
	if err != nil || !strings.Contains(r3.HTML, "QuickTest") {
		t.Fatalf("expected QuickTest final fallback, err=%v", err)
	}
}

func TestRouterSender_StrictModeRejectsUnlistedProject(t *testing.T) {
	router, err := NewRouterSender(MultiTenantConfig{
		Default: Config{
			Enabled:  false, // Even when EMAIL_ENABLED=false, strict mode must reject unlisted projects.
			Provider: ProviderSMTP,
			From:     "no-reply@quicknotify.example.com",
		},
		FallbackToDefault: false,
		Projects: []ProjectConfig{
			{
				ProjectID: "quicktest",
				From:      "no-reply@quicktest.example.com",
			},
		},
	}, zap.NewNop())
	if err != nil {
		t.Fatalf("NewRouterSender error: %v", err)
	}

	ctxUnlisted := domain.WithProjectID(context.Background(), "unknown_project")
	err = router.SendEmail(ctxUnlisted,
		domain.TargetInfo{Email: "user@example.com"},
		domain.ContentInfo{Type: "raw", Data: map[string]interface{}{"message": "hi"}},
	)
	if !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("expected ErrValidation in strict mode for unlisted project, got: %v", err)
	}
}

func TestNewRouterSender_FailFastValidation(t *testing.T) {
	logger := zap.NewNop()
	validDefault := Config{Enabled: false, Provider: ProviderSMTP, From: "no-reply@quicknotify.example.com"}

	// 1. Empty project_id
	if _, err := NewRouterSender(MultiTenantConfig{
		Default:           validDefault,
		FallbackToDefault: true,
		Projects:          []ProjectConfig{{ProjectID: "  "}},
	}, logger); err == nil {
		t.Fatalf("expected error for empty project_id")
	}

	// 2. Duplicate project_id (case-insensitive)
	if _, err := NewRouterSender(MultiTenantConfig{
		Default:           validDefault,
		FallbackToDefault: true,
		Projects: []ProjectConfig{
			{ProjectID: "QuickTest"},
			{ProjectID: "quicktest"},
		},
	}, logger); err == nil {
		t.Fatalf("expected error for duplicate project_id")
	}

	// 3. Invalid project config (enabled resend without api key)
	if _, err := NewRouterSender(MultiTenantConfig{
		Default:           validDefault,
		FallbackToDefault: true,
		Projects: []ProjectConfig{
			{
				ProjectID: "quicktest",
				Enabled:   boolPtr(true),
				Provider:  ProviderResend,
				From:      "no-reply@quicktest.example.com",
			},
		},
	}, logger); err == nil {
		t.Fatalf("expected fail-fast error for project missing resend_api_key")
	}
}
