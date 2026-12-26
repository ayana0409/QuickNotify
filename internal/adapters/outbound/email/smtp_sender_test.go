package email

import (
	"bufio"
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"testing"

	"quicknotify/internal/core/domain"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestSMTPSender_ValidationRejectsBeforeSend(t *testing.T) {
	sender := NewSMTPSender(Config{
		Host:    "localhost",
		Port:    587,
		From:    "no-reply@quicknotify.example.com",
		Enabled: false,
	}, zap.NewNop())

	// 1. CRLF injection in target email
	err := sender.SendEmail(context.Background(),
		domain.TargetInfo{Email: "user@example.com\r\nBcc: attacker@example.com"},
		domain.ContentInfo{Type: "raw", Data: map[string]interface{}{"message": "hi"}},
	)
	if !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("expected ErrValidation for CRLF in target email, got: %v", err)
	}

	// 2. Invalid sender email
	badFromSender := NewSMTPSender(Config{
		Host:    "localhost",
		Port:    587,
		From:    "invalid-sender",
		Enabled: false,
	}, zap.NewNop())
	err = badFromSender.SendEmail(context.Background(),
		domain.TargetInfo{Email: "user@example.com"},
		domain.ContentInfo{Type: "raw", Data: map[string]interface{}{"message": "hi"}},
	)
	if !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("expected ErrValidation for invalid From address, got: %v", err)
	}

	// 3. Invalid resetUrl scheme in password_reset template
	err = sender.SendEmail(context.Background(),
		domain.TargetInfo{Email: "user@example.com"},
		domain.ContentInfo{
			Type:       "template",
			TemplateID: "password_reset",
			Subject:    "Reset",
			Data:       map[string]interface{}{"resetUrl": "javascript:alert(1)"},
		},
	)
	if !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("expected ErrValidation for invalid resetUrl scheme, got: %v", err)
	}
}

func TestSMTPSender_DisabledModeSafeLogging(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	logger := zap.New(core)

	sender := NewSMTPSender(Config{
		From:    "no-reply@quicknotify.example.com",
		Enabled: false,
	}, logger)

	secretToken := "secret_reset_token_998877"
	resetURL := "https://quicktest.example.com/reset-password?token=" + secretToken

	ctx := domain.WithEventID(context.Background(), "evt_pwd_reset_123")
	err := sender.SendEmail(ctx,
		domain.TargetInfo{Email: "user@example.com"},
		domain.ContentInfo{
			Type:       "template",
			TemplateID: "password_reset",
			Subject:    "Đặt lại mật khẩu",
			Data: map[string]interface{}{
				"fullName": "Nguyễn Văn A",
				"resetUrl": resetURL,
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
	if ctxMap["event_id"] != "evt_pwd_reset_123" ||
		ctxMap["provider"] != "smtp" ||
		ctxMap["to"] != "user@example.com" ||
		ctxMap["template_id"] != "password_reset" {
		t.Fatalf("unexpected metadata logged: %+v", ctxMap)
	}

	for _, field := range entries[0].Context {
		if strings.Contains(field.String, secretToken) || strings.Contains(field.String, "reset-password") {
			t.Fatalf("sensitive resetUrl/token leaked in log field %q: %q", field.Key, field.String)
		}
		if field.Key == "body" || field.Key == "resetUrl" {
			t.Fatalf("unexpected sensitive log field %q", field.Key)
		}
	}
}

func TestSMTPSender_SynchronousDeliveryViaMockSMTPServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen error: %v", err)
	}
	defer ln.Close()

	receivedCh := make(chan string, 1)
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
					writeLine("250 2.0.0 OK")
					receivedCh <- dataBuf.String()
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
			case strings.HasPrefix(upper, "MAIL FROM:"):
				writeLine("250 OK")
			case strings.HasPrefix(upper, "RCPT TO:"):
				writeLine("250 OK")
			case upper == "DATA":
				writeLine("354 End data with <CR><LF>.<CR><LF>")
				inData = true
			case upper == "QUIT":
				writeLine("221 Bye")
				return
			default:
				writeLine("250 OK")
			}
		}
	}()

	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)

	sender := NewSMTPSender(Config{
		Host:    host,
		Port:    port,
		From:    "QuickTest <no-reply@quicktest.example.com>",
		Enabled: true,
	}, zap.NewNop())

	ctx := domain.WithEventID(context.Background(), "evt_smtp_ok")
	err = sender.SendEmail(ctx,
		domain.TargetInfo{Email: "user@example.com"},
		domain.ContentInfo{
			Type:       "template",
			TemplateID: "password_reset",
			Subject:    "Đặt lại mật khẩu tài khoản QuickTest",
			Data: map[string]interface{}{
				"fullName": "<script>alert(1)</script>",
				"resetUrl": "https://quicktest.example.com/reset-password?token=tok_123",
			},
		},
	)
	if err != nil {
		t.Fatalf("expected synchronous SMTP delivery to succeed, got: %v", err)
	}

	wireMsg := <-receivedCh
	for _, expected := range []string{
		"Subject: =?utf-8?b?",
		"MIME-Version: 1.0",
		"multipart/alternative",
		"&lt;script&gt;alert(1)&lt;/script&gt;",
		"https://quicktest.example.com/reset-password?token=tok_123",
	} {
		if !strings.Contains(wireMsg, expected) {
			t.Fatalf("expected wire SMTP message to contain %q, got:\n%s", expected, wireMsg)
		}
	}
}

func TestSMTPSender_ConnectionErrorReturnsDeliveryFailed(t *testing.T) {
	// Reserve an ephemeral port and close it immediately to guarantee connection failure.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen error: %v", err)
	}
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	_ = ln.Close()

	sender := NewSMTPSender(Config{
		Host:    host,
		Port:    port,
		From:    "no-reply@quicknotify.example.com",
		Enabled: true,
	}, zap.NewNop())

	err = sender.SendEmail(context.Background(),
		domain.TargetInfo{Email: "user@example.com"},
		domain.ContentInfo{Type: "raw", Data: map[string]interface{}{"message": "hello"}},
	)
	if !errors.Is(err, domain.ErrDeliveryFailed) {
		t.Fatalf("expected ErrDeliveryFailed on connection failure, got: %v", err)
	}
}
