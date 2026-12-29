package services

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"quicknotify/internal/core/domain"
	"quicknotify/internal/core/ports"

	"github.com/go-playground/validator/v10"
	"go.uber.org/zap"
)

// OutgoingWSPayload defines the envelope delivered to WebSocket clients.
type OutgoingWSPayload struct {
	EventID   string             `json:"event_id"`
	ProjectID string             `json:"project_id"`
	Scope     domain.Scope       `json:"scope"`
	Priority  string             `json:"priority,omitempty"`
	Content   domain.ContentInfo `json:"content"`
}

// Dispatcher coordinates incoming notifications and delivers them to target channels based on scope.
type Dispatcher struct {
	wsAdapter    ports.WSPort
	emailAdapter ports.EmailPort
	validator    *validator.Validate
	logger       *zap.Logger
}

// NewDispatcher creates a new Dispatcher service instance.
func NewDispatcher(
	wsAdapter ports.WSPort,
	emailAdapter ports.EmailPort,
	logger *zap.Logger,
) *Dispatcher {
	return &Dispatcher{
		wsAdapter:    wsAdapter,
		emailAdapter: emailAdapter,
		validator:    validator.New(),
		logger:       logger,
	}
}

// ProcessEvent validates and dispatches a notification event to configured delivery channels.
func (d *Dispatcher) ProcessEvent(ctx context.Context, env domain.NotificationEnvelope) error {
	// 1. Validate envelope payload integrity
	if err := d.validator.Struct(env); err != nil {
		d.logger.Error("Invalid notification envelope",
			zap.String("event_id", env.EventID),
			zap.Error(err),
		)
		return fmt.Errorf("%w: envelope validation failed: %v", domain.ErrValidation, err)
	}

	d.logger.Info("Processing notification event",
		zap.String("event_id", env.EventID),
		zap.String("project_id", env.ProjectID),
		zap.String("scope", string(env.Scope)),
	)

	// 2. Iterate through requested output channels without short-circuiting on a single channel failure
	var channelErrs []error
	for _, channel := range env.Channels {
		switch channel {
		case domain.ChannelWebSocket:
			d.dispatchWebSocket(env)

		case domain.ChannelEmail:
			if err := d.dispatchEmail(ctx, env); err != nil {
				channelErrs = append(channelErrs, err)
			}

		default:
			d.logger.Warn("Unsupported channel skipped",
				zap.String("channel", string(channel)),
				zap.String("event_id", env.EventID),
			)
		}
	}

	return errors.Join(channelErrs...)
}

// dispatchWebSocket handles serialization and delivery via the WebSocket port.
func (d *Dispatcher) dispatchWebSocket(env domain.NotificationEnvelope) {
	if d.wsAdapter == nil {
		d.logger.Warn("WebSocket adapter is not configured")
		return
	}

	payloadObj := OutgoingWSPayload{
		EventID:   env.EventID,
		ProjectID: env.ProjectID,
		Scope:     env.Scope,
		Priority:  env.Priority,
		Content:   env.Content,
	}

	payloadBytes, err := json.Marshal(payloadObj)
	if err != nil {
		d.logger.Error("Failed to serialize WebSocket outgoing payload",
			zap.String("event_id", env.EventID),
			zap.Error(err),
		)
		return
	}

	switch env.Scope {
	case domain.ScopeUser:
		if env.Target.UserID == "" {
			d.logger.Warn("Scope 'user' specified but target user_id is empty",
				zap.String("event_id", env.EventID),
			)
			return
		}
		if err := d.wsAdapter.PushToClient(env.ProjectID, env.Target.UserID, payloadBytes); err != nil {
			d.logger.Error("Failed to push to client", zap.Error(err))
		}

	case domain.ScopeProjectGlobal:
		if err := d.wsAdapter.PushToProject(env.ProjectID, payloadBytes); err != nil {
			d.logger.Error("Failed to push to project", zap.Error(err))
		}

	case domain.ScopeSystemGlobal:
		if err := d.wsAdapter.PushToAll(payloadBytes); err != nil {
			d.logger.Error("Failed to broadcast to all", zap.Error(err))
		}
	}
}

// dispatchEmail handles synchronous delivery via the Email port and propagates errors.
func (d *Dispatcher) dispatchEmail(ctx context.Context, env domain.NotificationEnvelope) error {
	if d.emailAdapter == nil {
		d.logger.Warn("Email adapter is not configured")
		return fmt.Errorf("%w: email adapter is not configured", domain.ErrDeliveryFailed)
	}

	if env.Target.Email == "" {
		d.logger.Warn("Email channel requested but target email is empty",
			zap.String("event_id", env.EventID),
		)
		return fmt.Errorf("%w: target email is empty", domain.ErrValidation)
	}

	emailCtx := domain.WithProjectID(domain.WithEventID(ctx, env.EventID), env.ProjectID)
	if err := d.emailAdapter.SendEmail(emailCtx, env.Target, env.Content); err != nil {
		d.logger.Error("Failed to dispatch email",
			zap.String("event_id", env.EventID),
			zap.Error(err),
		)
		return err
	}

	return nil
}

