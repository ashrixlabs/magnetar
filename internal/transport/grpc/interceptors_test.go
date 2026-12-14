package grpc

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"uuid"
)

func TestRequestIDUnary_GeneratesRequestID(t *testing.T) {
	interceptor := RequestIDUnary()

	var gotID string

	_, err := interceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{
			FullMethod: "/magnetar.v1.ManagementService/Heartbeat",
		},
		func(ctx context.Context, req any) (any, error) {
			gotID = RequestIDFromContext(ctx)
			return "ok", nil
		},
	)
	if err != nil {
		t.Fatalf("interceptor returned error: %v", err)
	}

	if gotID == "" {
		t.Fatal("expected request ID to be generated")
	}

	if len(gotID) != 32 {
		t.Fatalf("expected 32-character hex ID, got %d characters", len(gotID))
	}

	if _, err := hex.DecodeString(gotID); err != nil {
		t.Fatalf("request ID is not valid hexadecimal: %v", err)
	}
}

func TestRequestIDUnary_GeneratesUniqueIDs(t *testing.T) {
	interceptor := RequestIDUnary()

	ids := make(map[string]struct{})

	for i := 0; i < 1000; i++ {
		var gotID string

		_, err := interceptor(
			context.Background(),
			nil,
			&grpc.UnaryServerInfo{
				FullMethod: "/magnetar.v1.ManagementService/Heartbeat",
			},
			func(ctx context.Context, req any) (any, error) {
				gotID = RequestIDFromContext(ctx)
				return nil, nil
			},
		)
		if err != nil {
			t.Fatalf("interceptor returned error: %v", err)
		}

		if gotID == "" {
			t.Fatal("expected request ID")
		}

		if _, exists := ids[gotID]; exists {
			t.Fatalf("duplicate request ID generated: %s", gotID)
		}

		ids[gotID] = struct{}{}
	}
}

func TestRequestIDUnary_HandlerReceivesRequestID(t *testing.T) {
	interceptor := RequestIDUnary()

	called := false

	_, err := interceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{
			FullMethod: "/magnetar.v1.IngestionService/UploadChunk",
		},
		func(ctx context.Context, req any) (any, error) {
			called = true

			if RequestIDFromContext(ctx) == "" {
				t.Fatal("handler did not receive request ID")
			}

			return nil, nil
		},
	)
	if err != nil {
		t.Fatalf("interceptor returned error: %v", err)
	}

	if !called {
		t.Fatal("expected handler to be called")
	}
}

func TestRecoveryUnary_RecoversPanic(t *testing.T) {
	var logs bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	interceptor := RecoveryUnary(logger)

	resp, err := interceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{
			FullMethod: "/magnetar.v1.ManagementService/Heartbeat",
		},
		func(ctx context.Context, req any) (any, error) {
			panic("sensitive internal detail")
		},
	)

	if err == nil {
		t.Fatal("expected error after panic")
	}

	if resp != nil {
		t.Fatal("expected nil response after panic")
	}

	if got := status.Code(err); got != codes.Internal {
		t.Fatalf("expected Internal, got %s", got)
	}

	if strings.Contains(err.Error(), "sensitive internal detail") {
		t.Fatal("panic details must not be returned to the client")
	}

	if !strings.Contains(logs.String(), "sensitive internal detail") {
		t.Fatal("expected panic details to be logged internally")
	}
}

func TestRecoveryUnary_DoesNotAffectSuccessfulHandler(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	interceptor := RecoveryUnary(logger)

	expected := "success"

	resp, err := interceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{
			FullMethod: "/magnetar.v1.ManagementService/Heartbeat",
		},
		func(ctx context.Context, req any) (any, error) {
			return expected, nil
		},
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if resp != expected {
		t.Fatalf("expected %q, got %v", expected, resp)
	}
}

func TestLoggingUnary_LogsRPCMetadata(t *testing.T) {
	var logs bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	interceptor := LoggingUnary(logger)

	request := "this-content-must-not-be-logged"

	_, err := interceptor(
		context.Background(),
		request,
		&grpc.UnaryServerInfo{
			FullMethod: "/magnetar.v1.IngestionService/UploadChunk",
		},
		func(ctx context.Context, req any) (any, error) {
			return nil, nil
		},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	output := logs.String()

	for _, expected := range []string{
		"/magnetar.v1.IngestionService/UploadChunk",
		"request_id",
		"duration",
		codes.OK.String(),
	} {
		if !strings.Contains(output, expected) {
			t.Errorf("expected logs to contain %q; got: %s", expected, output)
		}
	}

	if strings.Contains(output, request) {
		t.Fatal("request payload must not appear in logs")
	}
}

func TestLoggingUnary_LogsErrorStatus(t *testing.T) {
	var logs bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	interceptor := LoggingUnary(logger)

	_, err := interceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{
			FullMethod: "/magnetar.v1.ManagementService/Heartbeat",
		},
		func(ctx context.Context, req any) (any, error) {
			return nil, status.Error(codes.InvalidArgument, "invalid request")
		},
	)

	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %s", status.Code(err))
	}

	if !strings.Contains(logs.String(), codes.InvalidArgument.String()) {
		t.Fatal("expected InvalidArgument status in logs")
	}
}

type fakeAgentAuthenticator struct {
	agent agent.Agent
	err   error
	calls int
	hash  string
}

func (f *fakeAgentAuthenticator) GetAgentByCredentialHash(_ context.Context, hash string) (agent.Agent, error) {
	f.calls++
	f.hash = hash
	return f.agent, f.err
}

func TestAuthenticationUnary(t *testing.T) {
	issued, err := agent.GenerateCredential()
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name          string
		authorization []string
		agent         agent.Agent
		repositoryErr error
		wantCode      codes.Code
		wantHandler   bool
		wantAgentID   string
		wantRepoCalls int
	}{
		{
			name:          "valid active agent",
			authorization: []string{"Bearer " + issued.Plaintext},
			agent: agent.Agent{
				ID:                  "agent-123",
				Status:              agent.AgentStatusActive,
				CredentialExpiresAt: time.Now().Add(30 * time.Second),
			},
			wantCode:      codes.OK,
			wantHandler:   true,
			wantAgentID:   "agent-123",
			wantRepoCalls: 1,
		},
		{
			name:          "missing authorization",
			wantCode:      codes.Unauthenticated,
			wantRepoCalls: 0,
		},
		{
			name:          "empty authorization credential",
			authorization: []string{""},
			wantCode:      codes.Unauthenticated,
			wantRepoCalls: 0,
		},
		{
			name:          "bearer scheme without credential",
			authorization: []string{"Bearer"},
			wantCode:      codes.Unauthenticated,
			wantRepoCalls: 0,
		},
		{
			name: "duplicate authorization headers",
			authorization: []string{
				"Bearer " + issued.Plaintext,
				"Bearer " + issued.Plaintext,
			},
			wantCode:      codes.Unauthenticated,
			wantRepoCalls: 0,
		},
		{
			name:          "invalid authorization scheme",
			authorization: []string{"Basic " + issued.Plaintext},
			wantCode:      codes.Unauthenticated,
			wantRepoCalls: 0,
		},
		{
			name:          "malformed bearer credential",
			authorization: []string{"Bearer invalid"},
			wantCode:      codes.Unauthenticated,
			wantRepoCalls: 0,
		},
		{
			name:          "unknown credential",
			authorization: []string{"Bearer " + issued.Plaintext},
			repositoryErr: repository.ErrNotFound,
			wantCode:      codes.Unauthenticated,
			wantRepoCalls: 1,
		},
		{
			name:          "disabled agent",
			authorization: []string{"Bearer " + issued.Plaintext},
			agent: agent.Agent{
				ID:     "agent-123",
				Status: agent.AgentStatusDisabled,
			},
			wantCode:      codes.Unauthenticated,
			wantRepoCalls: 1,
		},
		{
			name:          "repository failure",
			authorization: []string{"Bearer " + issued.Plaintext},
			repositoryErr: errors.New("database connection failed"),
			wantCode:      codes.Unavailable,
			wantRepoCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := &fakeAgentAuthenticator{
				agent: tt.agent,
				err:   tt.repositoryErr,
			}

			// service := agent.NewAgentService(repo)

			interceptor := AuthenticationUnary(repo, time.Now)

			ctx := context.Background()
			if tt.authorization != nil {
				ctx = metadata.NewIncomingContext(
					ctx,
					metadata.Pairs(authorizationHeader, tt.authorization[0]),
				)

				if len(tt.authorization) > 1 {
					md := metadata.Pairs(
						authorizationHeader,
						tt.authorization[0],
					)
					md.Append(authorizationHeader, tt.authorization[1])
					ctx = metadata.NewIncomingContext(ctx, md)
				}
			}

			handlerCalled := false

			handler := func(
				ctx context.Context,
				req any,
			) (any, error) {
				handlerCalled = true

				principal, err := agent.PrincipalFromContext(ctx)
				if err != nil {
					t.Fatalf("principal missing from context: %v", err)
				}

				if principal.AgentID != tt.wantAgentID {
					t.Errorf(
						"AgentID = %q, want %q",
						principal.AgentID,
						tt.wantAgentID,
					)
				}

				return "ok", nil
			}

			_, callErr := interceptor(
				ctx,
				nil,
				&grpc.UnaryServerInfo{},
				handler,
			)

			if got := status.Code(callErr); got != tt.wantCode {
				t.Errorf("status code = %v, want %v", got, tt.wantCode)
			}

			if handlerCalled != tt.wantHandler {
				t.Errorf(
					"handler called = %v, want %v",
					handlerCalled,
					tt.wantHandler,
				)
			}

			if repo.calls != tt.wantRepoCalls {
				t.Errorf(
					"repository calls = %d, want %d",
					repo.calls,
					tt.wantRepoCalls,
				)
			}

			if tt.wantRepoCalls == 1 {
				expectedHash, err := agent.CredentialHash(issued.Plaintext)
				if err != nil {
					t.Fatal(err)
				}

				if repo.hash != string(expectedHash) {
					t.Error("repository received an incorrect credential hash")
				}
			}
		})
	}
}

func TestAuthenticationRejectsExpiredCredential(t *testing.T) {
	issued, err := agent.GenerateCredential()
	if err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)

	agent := agent.Agent{
		ID:                  uuid.New().String(),
		Status:              agent.AgentStatusActive,
		CredentialExpiresAt: now,
	}

	authenticator := &fakeAgentAuthenticator{
		agent: agent,
	}

	interceptor := AuthenticationUnary(
		authenticator,
		func() time.Time { return now },
	)

	ctx := metadata.NewIncomingContext(
		context.Background(),
		metadata.Pairs("authorization", "Bearer "+issued.Plaintext),
	)

	handlerCalled := false

	_, err = interceptor(
		ctx,
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/magnetar.IngestionService/UploadChunk"},
		func(context.Context, any) (any, error) {
			handlerCalled = true
			return nil, nil
		},
	)

	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", status.Code(err))
	}

	if handlerCalled {
		t.Fatal("handler must not execute for an expired credential")
	}
}
