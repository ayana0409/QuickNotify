package email

import (
	"bytes"
	"fmt"
	"mime"
	"mime/multipart"
	"net/mail"
	"net/textproto"
	"strings"
	"time"

	"quicknotify/internal/core/domain"
)

const defaultEmailSubject = "QuickNotify Notification"

// containsHeaderInjection returns true if s contains CR, LF, or NUL bytes.
func containsHeaderInjection(s string) bool {
	return strings.ContainsAny(s, "\r\n\x00")
}

// validateEmailAddress rejects header injection characters and validates email syntax per RFC 5322.
func validateEmailAddress(raw string) (*mail.Address, error) {
	if containsHeaderInjection(raw) {
		return nil, fmt.Errorf("%w: email address contains illegal control characters", domain.ErrValidation)
	}

	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: email address is empty", domain.ErrValidation)
	}

	parsed, err := mail.ParseAddress(trimmed)
	if err != nil || parsed.Address == "" {
		return nil, fmt.Errorf("%w: invalid email address %q", domain.ErrValidation, trimmed)
	}

	return parsed, nil
}

// sanitizeHeaderValue strips CR, LF, and NUL bytes from header values such as Subject.
func sanitizeHeaderValue(val string) string {
	replacer := strings.NewReplacer("\r", "", "\n", "", "\x00", "")
	return strings.TrimSpace(replacer.Replace(val))
}

// resolveSubject determines the email subject with fallback:
// Content.Subject -> Content.Data["subject"] -> defaultEmailSubject.
func resolveSubject(content domain.ContentInfo) string {
	if s := sanitizeHeaderValue(content.Subject); s != "" {
		return s
	}
	if content.Data != nil {
		if rawSubj, ok := content.Data["subject"].(string); ok {
			if s := sanitizeHeaderValue(rawSubj); s != "" {
				return s
			}
		}
	}
	return defaultEmailSubject
}

// encodeSubjectRFC2047 encodes a UTF-8 subject using RFC 2047 Base64 encoding.
func encodeSubjectRFC2047(subject string) string {
	return mime.BEncoding.Encode("utf-8", sanitizeHeaderValue(subject))
}

// buildMIMEMessage constructs an RFC 5322 compliant email payload.
// When htmlBody is non-empty, it produces a multipart/alternative message containing both text/plain and text/html.
func buildMIMEMessage(fromHeader, toHeader, subject, textBody, htmlBody string) ([]byte, error) {
	if containsHeaderInjection(fromHeader) || containsHeaderInjection(toHeader) {
		return nil, fmt.Errorf("%w: email headers contain illegal control characters", domain.ErrValidation)
	}

	var buf bytes.Buffer
	encodedSubject := encodeSubjectRFC2047(subject)
	dateHeader := time.Now().UTC().Format(time.RFC1123Z)

	fmt.Fprintf(&buf, "From: %s\r\n", fromHeader)
	fmt.Fprintf(&buf, "To: %s\r\n", toHeader)
	fmt.Fprintf(&buf, "Subject: %s\r\n", encodedSubject)
	fmt.Fprintf(&buf, "Date: %s\r\n", dateHeader)
	buf.WriteString("MIME-Version: 1.0\r\n")

	if htmlBody == "" {
		buf.WriteString("Content-Type: text/plain; charset=UTF-8\r\n\r\n")
		buf.WriteString(textBody)
		return buf.Bytes(), nil
	}

	mw := multipart.NewWriter(&buf)
	fmt.Fprintf(&buf, "Content-Type: multipart/alternative; boundary=%q\r\n\r\n", mw.Boundary())

	textHeader := make(textproto.MIMEHeader)
	textHeader.Set("Content-Type", "text/plain; charset=UTF-8")
	textPart, err := mw.CreatePart(textHeader)
	if err != nil {
		return nil, fmt.Errorf("create text/plain part: %w", err)
	}
	if _, err := textPart.Write([]byte(textBody)); err != nil {
		return nil, fmt.Errorf("write text/plain part: %w", err)
	}

	htmlHeader := make(textproto.MIMEHeader)
	htmlHeader.Set("Content-Type", "text/html; charset=UTF-8")
	htmlPart, err := mw.CreatePart(htmlHeader)
	if err != nil {
		return nil, fmt.Errorf("create text/html part: %w", err)
	}
	if _, err := htmlPart.Write([]byte(htmlBody)); err != nil {
		return nil, fmt.Errorf("write text/html part: %w", err)
	}

	if err := mw.Close(); err != nil {
		return nil, fmt.Errorf("close multipart writer: %w", err)
	}

	return buf.Bytes(), nil
}
