package email

import (
	"fmt"
	"strings"

	"quicknotify/internal/core/ports"

	"go.uber.org/zap"
)

const (
	// ProviderSMTP delivers emails via SMTP (STARTTLS or Implicit TLS).
	ProviderSMTP = "smtp"
	// ProviderResend delivers emails via the Resend HTTP API.
	ProviderResend = "resend"
)

// NewSender validates email configuration fail-fast and returns the configured EmailPort adapter.
func NewSender(cfg Config, logger *zap.Logger) (ports.EmailPort, error) {
	provider := strings.ToLower(strings.TrimSpace(cfg.Provider))
	if provider == "" {
		provider = ProviderSMTP
	}

	if provider != ProviderSMTP && provider != ProviderResend {
		return nil, fmt.Errorf("unsupported email provider %q (must be %q or %q)", cfg.Provider, ProviderSMTP, ProviderResend)
	}

	if cfg.Enabled {
		if _, err := validateEmailAddress(cfg.From); err != nil {
			return nil, fmt.Errorf("invalid EMAIL_FROM: %w", err)
		}

		switch provider {
		case ProviderSMTP:
			if strings.TrimSpace(cfg.Host) == "" {
				return nil, fmt.Errorf("EMAIL_HOST is required when EMAIL_ENABLED=true and EMAIL_PROVIDER=smtp")
			}
		case ProviderResend:
			if strings.TrimSpace(cfg.ResendAPIKey) == "" {
				return nil, fmt.Errorf("RESEND_API_KEY is required when EMAIL_ENABLED=true and EMAIL_PROVIDER=resend")
			}
		}
	}

	switch provider {
	case ProviderResend:
		return NewResendSender(cfg, logger), nil
	default:
		return NewSMTPSender(cfg, logger), nil
	}
}
