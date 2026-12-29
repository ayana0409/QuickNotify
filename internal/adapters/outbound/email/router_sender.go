package email

import (
	"context"
	"fmt"
	"strings"

	"quicknotify/internal/core/domain"
	"quicknotify/internal/core/ports"

	"go.uber.org/zap"
)

// ProjectConfig defines per-project email settings loaded from EMAIL_PROJECTS.
// Omitted fields inherit values from the global EMAIL_* default configuration.
type ProjectConfig struct {
	ProjectID      string `json:"project_id"`
	DefaultAppName string `json:"default_app_name,omitempty"`
	Enabled        *bool  `json:"enabled,omitempty"`
	Provider       string `json:"provider,omitempty"`
	Host           string `json:"host,omitempty"`
	Port           *int   `json:"port,omitempty"`
	Username       string `json:"username,omitempty"`
	Password       string `json:"password,omitempty"`
	From           string `json:"from,omitempty"`
	ResendAPIKey   string `json:"resend_api_key,omitempty"`
}

// MultiTenantConfig bundles the default email configuration, fallback policy, and per-project overrides.
type MultiTenantConfig struct {
	Default           Config
	FallbackToDefault bool
	Projects          []ProjectConfig
}

// RouterSender routes email delivery to a project-specific EmailPort or falls back to the default sender.
type RouterSender struct {
	defaultSender     ports.EmailPort
	projectSenders    map[string]ports.EmailPort
	fallbackToDefault bool
	logger            *zap.Logger
}

// mergeProjectConfig overlays non-empty ProjectConfig fields onto the base default Config.
func mergeProjectConfig(base Config, override ProjectConfig) Config {
	merged := base

	if override.Enabled != nil {
		merged.Enabled = *override.Enabled
	}
	if v := strings.TrimSpace(override.Provider); v != "" {
		merged.Provider = v
	}
	if v := strings.TrimSpace(override.Host); v != "" {
		merged.Host = v
	}
	if override.Port != nil {
		merged.Port = *override.Port
	}
	if v := strings.TrimSpace(override.Username); v != "" {
		merged.Username = v
	}
	if v := strings.TrimSpace(override.Password); v != "" {
		merged.Password = v
	}
	if v := strings.TrimSpace(override.From); v != "" {
		merged.From = v
	}
	if v := strings.TrimSpace(override.ResendAPIKey); v != "" {
		merged.ResendAPIKey = v
	}
	if v := strings.TrimSpace(override.DefaultAppName); v != "" {
		merged.DefaultAppName = v
	}

	return merged
}

// NewRouterSender validates all project configurations fail-fast and returns a multi-tenant EmailPort router.
func NewRouterSender(cfg MultiTenantConfig, logger *zap.Logger) (ports.EmailPort, error) {
	var defaultSender ports.EmailPort
	if cfg.FallbackToDefault || len(cfg.Projects) == 0 || cfg.Default.Enabled {
		s, err := NewSender(cfg.Default, logger)
		if err != nil {
			return nil, fmt.Errorf("default email config: %w", err)
		}
		defaultSender = s
	}

	projectSenders := make(map[string]ports.EmailPort, len(cfg.Projects))
	for i, proj := range cfg.Projects {
		projectID := strings.ToLower(strings.TrimSpace(proj.ProjectID))
		if projectID == "" {
			return nil, fmt.Errorf("EMAIL_PROJECTS[%d]: project_id is required", i)
		}
		if _, exists := projectSenders[projectID]; exists {
			return nil, fmt.Errorf("EMAIL_PROJECTS[%d]: duplicate project_id %q", i, projectID)
		}

		mergedCfg := mergeProjectConfig(cfg.Default, proj)
		sender, err := NewSender(mergedCfg, logger)
		if err != nil {
			return nil, fmt.Errorf("EMAIL_PROJECTS[%q]: %w", projectID, err)
		}
		projectSenders[projectID] = sender
	}

	return &RouterSender{
		defaultSender:     defaultSender,
		projectSenders:    projectSenders,
		fallbackToDefault: cfg.FallbackToDefault,
		logger:            logger,
	}, nil
}

// SendEmail resolves the target project's EmailPort from context and dispatches the email.
func (r *RouterSender) SendEmail(ctx context.Context, target domain.TargetInfo, content domain.ContentInfo) error {
	projectID := strings.ToLower(strings.TrimSpace(domain.ProjectIDFromContext(ctx)))
	if projectID != "" {
		if sender, ok := r.projectSenders[projectID]; ok {
			return sender.SendEmail(ctx, target, content)
		}
	}

	if r.fallbackToDefault && r.defaultSender != nil {
		return r.defaultSender.SendEmail(ctx, target, content)
	}

	return fmt.Errorf("%w: no email configuration registered for project %q", domain.ErrValidation, projectID)
}
