package email

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/mail"
	"net/smtp"
	"time"

	"quicknotify/internal/core/domain"
	"quicknotify/internal/core/ports"

	"go.uber.org/zap"
)

const defaultSMTPTimeout = 10 * time.Second

// Config holds email provider and SMTP server connection parameters.
type Config struct {
	Provider       string `mapstructure:"provider"`
	Host           string `mapstructure:"host"`
	Port           int    `mapstructure:"port"`
	Username       string `mapstructure:"username"`
	Password       string `mapstructure:"password"`
	From           string `mapstructure:"from"`
	ResendAPIKey   string `mapstructure:"resend_api_key"`
	DefaultAppName string `mapstructure:"default_app_name" json:"default_app_name"`
	Enabled        bool   `mapstructure:"enabled"` // Toggle actual sending vs mock logging
}

// SMTPSender implements ports.EmailPort for synchronous SMTP email delivery.
type SMTPSender struct {
	cfg    Config
	logger *zap.Logger
}

// NewSMTPSender creates a new SMTPSender instance.
func NewSMTPSender(cfg Config, logger *zap.Logger) ports.EmailPort {
	return &SMTPSender{
		cfg:    cfg,
		logger: logger,
	}
}

// formatHeaderAddress formats a parsed mail.Address for RFC 5322 headers.
func formatHeaderAddress(addr *mail.Address) string {
	if addr.Name != "" {
		return addr.String()
	}
	return addr.Address
}

// SendEmail validates inputs, renders content, and delivers an email synchronously via SMTP.
func (s *SMTPSender) SendEmail(ctx context.Context, target domain.TargetInfo, content domain.ContentInfo) error {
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
			zap.String("provider", "smtp"),
			zap.String("to", toAddr.Address),
			zap.String("subject", subject),
			zap.String("template_id", content.TemplateID),
		)
		return nil
	}

	message, err := buildMIMEMessage(
		formatHeaderAddress(fromAddr),
		formatHeaderAddress(toAddr),
		subject,
		rendered.Text,
		rendered.HTML,
	)
	if err != nil {
		return err
	}

	if err := s.deliverSMTP(ctx, fromAddr.Address, toAddr.Address, message); err != nil {
		s.logger.Error("Failed to send SMTP email",
			zap.String("event_id", eventID),
			zap.String("project_id", projectID),
			zap.String("provider", "smtp"),
			zap.String("to", toAddr.Address),
			zap.String("template_id", content.TemplateID),
			zap.Error(err),
		)
		return err
	}

	s.logger.Info("Email sent successfully via SMTP",
		zap.String("event_id", eventID),
		zap.String("project_id", projectID),
		zap.String("provider", "smtp"),
		zap.String("to", toAddr.Address),
		zap.String("template_id", content.TemplateID),
	)
	return nil
}

// deliverSMTP connects to the SMTP server (supporting Implicit TLS on port 465 and STARTTLS on other ports)
// and transmits the RFC 5322 message synchronously within defaultSMTPTimeout.
func (s *SMTPSender) deliverSMTP(ctx context.Context, fromEnvelope, toEnvelope string, message []byte) error {
	dialCtx, cancel := context.WithTimeout(ctx, defaultSMTPTimeout)
	defer cancel()

	addr := fmt.Sprintf("%s:%d", s.cfg.Host, s.cfg.Port)
	tlsCfg := &tls.Config{
		ServerName: s.cfg.Host,
		MinVersion: tls.VersionTLS12,
	}

	var conn net.Conn
	var err error
	netDialer := &net.Dialer{Timeout: defaultSMTPTimeout}

	if s.cfg.Port == 465 {
		tlsDialer := &tls.Dialer{
			NetDialer: netDialer,
			Config:    tlsCfg,
		}
		conn, err = tlsDialer.DialContext(dialCtx, "tcp", addr)
	} else {
		conn, err = netDialer.DialContext(dialCtx, "tcp", addr)
	}
	if err != nil {
		return fmt.Errorf("%w: dial smtp %s: %v", domain.ErrDeliveryFailed, addr, err)
	}

	if deadline, ok := dialCtx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}

	client, err := smtp.NewClient(conn, s.cfg.Host)
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("%w: create smtp client: %v", domain.ErrDeliveryFailed, err)
	}
	defer client.Close()

	if s.cfg.Port != 465 {
		if ok, _ := client.Extension("STARTTLS"); ok {
			if err := client.StartTLS(tlsCfg); err != nil {
				return fmt.Errorf("%w: starttls: %v", domain.ErrDeliveryFailed, err)
			}
		}
	}

	if s.cfg.Username != "" && s.cfg.Password != "" {
		auth := smtp.PlainAuth("", s.cfg.Username, s.cfg.Password, s.cfg.Host)
		if err := client.Auth(auth); err != nil {
			return fmt.Errorf("%w: smtp auth: %v", domain.ErrDeliveryFailed, err)
		}
	}

	if err := client.Mail(fromEnvelope); err != nil {
		return fmt.Errorf("%w: smtp MAIL FROM: %v", domain.ErrDeliveryFailed, err)
	}
	if err := client.Rcpt(toEnvelope); err != nil {
		return fmt.Errorf("%w: smtp RCPT TO: %v", domain.ErrDeliveryFailed, err)
	}

	writer, err := client.Data()
	if err != nil {
		return fmt.Errorf("%w: smtp DATA: %v", domain.ErrDeliveryFailed, err)
	}
	if _, err := writer.Write(message); err != nil {
		_ = writer.Close()
		return fmt.Errorf("%w: write smtp body: %v", domain.ErrDeliveryFailed, err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("%w: finalize smtp data: %v", domain.ErrDeliveryFailed, err)
	}

	if err := client.Quit(); err != nil {
		return fmt.Errorf("%w: smtp QUIT: %v", domain.ErrDeliveryFailed, err)
	}

	return nil
}
