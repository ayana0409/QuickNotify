package services

import (
	"context"
	"errors"
	"fmt"
	"quicknotify/internal/core/domain"
	"testing"

	"go.uber.org/zap"
)

type mockWSPort struct {
	pushedClient  []string
	pushedProject []string
	pushedAll     bool
}

func (m *mockWSPort) PushToClient(projectID, userID string, payload []byte) error {
	m.pushedClient = append(m.pushedClient, projectID+":"+userID)
	return nil
}

func (m *mockWSPort) PushToProject(projectID string, payload []byte) error {
	m.pushedProject = append(m.pushedProject, projectID)
	return nil
}

func (m *mockWSPort) PushToAll(payload []byte) error {
	m.pushedAll = true
	return nil
}

type mockEmailPort struct {
	sentEmails    []string
	lastEventID   string
	lastProjectID string
	lastContent   domain.ContentInfo
	returnErr     error
}

func (m *mockEmailPort) SendEmail(ctx context.Context, target domain.TargetInfo, content domain.ContentInfo) error {
	m.sentEmails = append(m.sentEmails, target.Email)
	m.lastEventID = domain.EventIDFromContext(ctx)
	m.lastProjectID = domain.ProjectIDFromContext(ctx)
	m.lastContent = content
	return m.returnErr
}

func TestDispatcher_ProcessEvent(t *testing.T) {
	logger := zap.NewNop()
	wsMock := &mockWSPort{}
	emailMock := &mockEmailPort{}
	dispatcher := NewDispatcher(wsMock, emailMock, logger)
	ctx := context.Background()

	// 1. Test User Scope WebSocket & Email
	envUser := domain.NotificationEnvelope{
		EventID:   "evt_001",
		ProjectID: "quicktest",
		Scope:     domain.ScopeUser,
		Channels:  []domain.Channel{domain.ChannelWebSocket, domain.ChannelEmail},
		Target: domain.TargetInfo{
			UserID: "usr_123",
			Email:  "user@example.com",
		},
		Content: domain.ContentInfo{
			Type: "raw",
			Data: map[string]interface{}{"message": "hello"},
		},
	}

	if err := dispatcher.ProcessEvent(ctx, envUser); err != nil {
		t.Fatalf("failed to process user event: %v", err)
	}

	if len(wsMock.pushedClient) != 1 || wsMock.pushedClient[0] != "quicktest:usr_123" {
		t.Fatalf("expected ws push to client quicktest:usr_123, got: %v", wsMock.pushedClient)
	}
	if len(emailMock.sentEmails) != 1 || emailMock.sentEmails[0] != "user@example.com" {
		t.Fatalf("expected email to user@example.com, got: %v", emailMock.sentEmails)
	}

	// 2. Test Project Global Scope
	envProject := domain.NotificationEnvelope{
		EventID:   "evt_002",
		ProjectID: "quickbite",
		Scope:     domain.ScopeProjectGlobal,
		Channels:  []domain.Channel{domain.ChannelWebSocket},
		Content: domain.ContentInfo{
			Type: "raw",
			Data: map[string]interface{}{"message": "voucher"},
		},
	}

	if err := dispatcher.ProcessEvent(ctx, envProject); err != nil {
		t.Fatalf("failed to process project event: %v", err)
	}
	if len(wsMock.pushedProject) != 1 || wsMock.pushedProject[0] != "quickbite" {
		t.Fatalf("expected project broadcast to quickbite, got: %v", wsMock.pushedProject)
	}

	// 3. Test System Global Scope
	envSystem := domain.NotificationEnvelope{
		EventID:   "evt_003",
		ProjectID: "system",
		Scope:     domain.ScopeSystemGlobal,
		Channels:  []domain.Channel{domain.ChannelWebSocket},
		Content: domain.ContentInfo{
			Type: "raw",
			Data: map[string]interface{}{"message": "maintenance"},
		},
	}

	if err := dispatcher.ProcessEvent(ctx, envSystem); err != nil {
		t.Fatalf("failed to process system event: %v", err)
	}
	if !wsMock.pushedAll {
		t.Fatalf("expected system-wide broadcast")
	}

	// 4. Test Validation Failure (missing EventID)
	envInvalid := domain.NotificationEnvelope{
		ProjectID: "quicktest",
		Scope:     domain.ScopeUser,
		Channels:  []domain.Channel{domain.ChannelWebSocket},
	}
	if err := dispatcher.ProcessEvent(ctx, envInvalid); !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("expected ErrValidation for missing required fields, got: %v", err)
	}
}

func TestDispatcher_EmailErrorPropagationAndContext(t *testing.T) {
	logger := zap.NewNop()
	ctx := context.Background()

	// 1. EventID and Subject are propagated to EmailPort
	wsMock := &mockWSPort{}
	emailMock := &mockEmailPort{}
	dispatcher := NewDispatcher(wsMock, emailMock, logger)

	envEmail := domain.NotificationEnvelope{
		EventID:   "evt_pwd_reset_123",
		ProjectID: "quicktest",
		Scope:     domain.ScopeUser,
		Channels:  []domain.Channel{domain.ChannelEmail},
		Target:    domain.TargetInfo{Email: "user@example.com"},
		Content: domain.ContentInfo{
			Type:       "template",
			TemplateID: "password_reset",
			Subject:    "Đặt lại mật khẩu",
			Data:       map[string]interface{}{"fullName": "Tester"},
		},
	}
	if err := dispatcher.ProcessEvent(ctx, envEmail); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if emailMock.lastEventID != "evt_pwd_reset_123" {
		t.Fatalf("expected event_id evt_pwd_reset_123 in context, got: %q", emailMock.lastEventID)
	}
	if emailMock.lastProjectID != "quicktest" {
		t.Fatalf("expected project_id quicktest in context, got: %q", emailMock.lastProjectID)
	}
	if emailMock.lastContent.Subject != "Đặt lại mật khẩu" {
		t.Fatalf("expected subject to be forwarded, got: %q", emailMock.lastContent.Subject)
	}

	// 2. Multi-channel continues WebSocket even when Email delivery fails
	wsMock2 := &mockWSPort{}
	emailErrMock := &mockEmailPort{
		returnErr: fmt.Errorf("%w: smtp connection refused", domain.ErrDeliveryFailed),
	}
	dispatcher2 := NewDispatcher(wsMock2, emailErrMock, logger)

	envMulti := domain.NotificationEnvelope{
		EventID:   "evt_multi_err",
		ProjectID: "quicktest",
		Scope:     domain.ScopeUser,
		Channels:  []domain.Channel{domain.ChannelWebSocket, domain.ChannelEmail},
		Target:    domain.TargetInfo{UserID: "usr_456", Email: "user@example.com"},
		Content: domain.ContentInfo{
			Type: "raw",
			Data: map[string]interface{}{"message": "hello"},
		},
	}
	err := dispatcher2.ProcessEvent(ctx, envMulti)
	if !errors.Is(err, domain.ErrDeliveryFailed) {
		t.Fatalf("expected ErrDeliveryFailed, got: %v", err)
	}
	if len(wsMock2.pushedClient) != 1 || wsMock2.pushedClient[0] != "quicktest:usr_456" {
		t.Fatalf("expected WebSocket delivery to still run, got: %v", wsMock2.pushedClient)
	}

	// 3. Empty target email returns ErrValidation
	envEmptyEmail := domain.NotificationEnvelope{
		EventID:   "evt_empty_email",
		ProjectID: "quicktest",
		Scope:     domain.ScopeUser,
		Channels:  []domain.Channel{domain.ChannelEmail},
		Target:    domain.TargetInfo{},
		Content: domain.ContentInfo{
			Type: "raw",
			Data: map[string]interface{}{"message": "hello"},
		},
	}
	if err := dispatcher.ProcessEvent(ctx, envEmptyEmail); !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("expected ErrValidation for empty target email, got: %v", err)
	}
}

