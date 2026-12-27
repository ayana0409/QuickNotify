package domain

import (
	"context"
	"errors"
)

var (
	// ErrValidation indicates invalid notification input, target, or template parameters.
	ErrValidation = errors.New("validation error")

	// ErrDeliveryFailed indicates an upstream delivery failure (e.g., SMTP or HTTP API error).
	ErrDeliveryFailed = errors.New("delivery failed")
)

type contextKey string

const (
	eventIDContextKey   contextKey = "quicknotify_event_id"
	projectIDContextKey contextKey = "quicknotify_project_id"
)

// WithEventID attaches the notification event_id to ctx for downstream adapters.
func WithEventID(ctx context.Context, eventID string) context.Context {
	return context.WithValue(ctx, eventIDContextKey, eventID)
}

// EventIDFromContext extracts the notification event_id from ctx if present.
func EventIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if id, ok := ctx.Value(eventIDContextKey).(string); ok {
		return id
	}
	return ""
}

// WithProjectID attaches the notification project_id to ctx for downstream multi-tenant adapters.
func WithProjectID(ctx context.Context, projectID string) context.Context {
	return context.WithValue(ctx, projectIDContextKey, projectID)
}

// ProjectIDFromContext extracts the notification project_id from ctx if present.
func ProjectIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if id, ok := ctx.Value(projectIDContextKey).(string); ok {
		return id
	}
	return ""
}

// Scope represents the broadcasting scope level of a notification.
type Scope string

const (
	// ScopeUser targets a specific individual user within a project.
	ScopeUser Scope = "user"

	// ScopeProjectGlobal broadcasts to all connected clients within a specific project.
	ScopeProjectGlobal Scope = "project_global"

	// ScopeSystemGlobal broadcasts across the entire platform to all connected clients in all projects.
	ScopeSystemGlobal Scope = "system_global"
)

// Channel represents an output delivery channel.
type Channel string

const (
	ChannelWebSocket Channel = "websocket"
	ChannelEmail     Channel = "email"
)

// TargetInfo defines the target recipient details for personalized notifications.
type TargetInfo struct {
	UserID string `json:"user_id,omitempty"`
	Email  string `json:"email,omitempty"`
}

// ContentInfo defines the actual notification content and payload structure.
type ContentInfo struct {
	Type       string                 `json:"type"`                  // "raw" or "template"
	TemplateID string                 `json:"template_id,omitempty"` // Identifier when type is "template"
	Subject    string                 `json:"subject,omitempty"`     // Optional custom email subject
	Data       map[string]interface{} `json:"data"`                  // Dynamic key-value payload
}

// NotificationEnvelope is the standardized message envelope across the QuickNotify core.
type NotificationEnvelope struct {
	EventID   string      `json:"event_id" validate:"required"`
	ProjectID string      `json:"project_id" validate:"required"`
	Scope     Scope       `json:"scope" validate:"required,oneof=user project_global system_global"`
	Priority  string      `json:"priority,omitempty"` // e.g., "low", "normal", "high"
	Channels  []Channel   `json:"channels" validate:"required,min=1"`
	Target    TargetInfo  `json:"target"`
	Content   ContentInfo `json:"content" validate:"required"`
}

