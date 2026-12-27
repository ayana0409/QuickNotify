package email

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"quicknotify/internal/core/domain"
	"quicknotify/internal/core/ports"

	"go.uber.org/zap"
)

const (
	defaultResendBaseURL = "https://api.resend.com"
	defaultResendTimeout = 10 * time.Second
)

type resendEmailRequest struct {
	From    string   `json:"from"`
	To      []string `json:"to"`
	Subject string   `json:"subject"`
	Text    string   `json:"text,omitempty"`
	HTML    string   `json:"html,omitempty"`
}

// ResendSender implements ports.EmailPort using the Resend HTTP Email API.
type ResendSender struct {
	cfg        Config
	logger     *zap.Logger
	httpClient *http.Client
	baseURL    string
}

// NewResendSender creates a new ResendSender pointing to the production Resend API.
func NewResendSender(cfg Config, logger *zap.Logger) ports.EmailPort {
	return newResendSenderWithBaseURL(cfg, logger, defaultResendBaseURL)
}

func newResendSenderWithBaseURL(cfg Config, logger *zap.Logger, baseURL string) *ResendSender {
	return &ResendSender{
		cfg:        cfg,
		logger:     logger,
		httpClient: &http.Client{Timeout: defaultResendTimeout},
		baseURL:    strings.TrimRight(baseURL, "/"),
	}
}

// SendEmail validates inputs, renders content, and sends an email synchronously via Resend API.
func (s *ResendSender) SendEmail(ctx context.Context, target domain.TargetInfo, content domain.ContentInfo) error {
	toAddr, err := validateEmailAddress(target.Email)
	if err != nil {
		return fmt.Errorf("%w: invalid target email: %v", domain.ErrValidation, err)
	}

	fromAddr, err := validateEmailAddress(s.cfg.From)
	if err != nil {
		return fmt.Errorf("%w: invalid sender email: %v", domain.ErrValidation, err)
	}

	subject := resolveSubject(content)
	rendered, err := renderContentWithDefaultAppName(content, s.cfg.DefaultAppName)
	if err != nil {
		return err
	}

	eventID := domain.EventIDFromContext(ctx)
	projectID := domain.ProjectIDFromContext(ctx)

	if !s.cfg.Enabled {
		// Never log raw email body or resetUrl even in mock/dev mode.
		s.logger.Info("[DEV/DEMO] Email sending simulated (EMAIL_ENABLED=false)",
			zap.String("event_id", eventID),
			zap.String("project_id", projectID),
			zap.String("provider", ProviderResend),
			zap.String("to", toAddr.Address),
			zap.String("subject", subject),
			zap.String("template_id", content.TemplateID),
		)
		return nil
	}

	payload := resendEmailRequest{
		From:    formatHeaderAddress(fromAddr),
		To:      []string{toAddr.Address},
		Subject: subject,
		Text:    rendered.Text,
		HTML:    rendered.HTML,
	}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("%w: marshal resend payload: %v", domain.ErrValidation, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, defaultResendTimeout)
	defer cancel()

	endpoint := s.baseURL + "/emails"
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return fmt.Errorf("%w: build resend request: %v", domain.ErrDeliveryFailed, err)
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(s.cfg.ResendAPIKey))
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		s.logger.Error("Failed to send email via Resend API",
			zap.String("event_id", eventID),
			zap.String("project_id", projectID),
			zap.String("provider", ProviderResend),
			zap.String("to", toAddr.Address),
			zap.String("template_id", content.TemplateID),
			zap.Error(err),
		)
		return fmt.Errorf("%w: resend request failed: %v", domain.ErrDeliveryFailed, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		errSnippet, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		s.logger.Error("Resend API returned non-2xx status",
			zap.String("event_id", eventID),
			zap.String("project_id", projectID),
			zap.String("provider", ProviderResend),
			zap.String("to", toAddr.Address),
			zap.String("template_id", content.TemplateID),
			zap.Int("status_code", resp.StatusCode),
		)
		return fmt.Errorf("%w: resend API status %d: %s", domain.ErrDeliveryFailed, resp.StatusCode, strings.TrimSpace(string(errSnippet)))
	}

	s.logger.Info("Email sent successfully via Resend API",
		zap.String("event_id", eventID),
		zap.String("project_id", projectID),
		zap.String("provider", ProviderResend),
		zap.String("to", toAddr.Address),
		zap.String("template_id", content.TemplateID),
	)
	return nil
}
