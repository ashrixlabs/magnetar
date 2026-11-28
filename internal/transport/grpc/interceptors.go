package grpc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func LoggingUnary(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()

		resp, err := handler(ctx, req)

		logger.InfoContext(
			ctx,
			"grpc request",
			"method", info.FullMethod,
			"request_id", RequestIDFromContext(ctx),
			"duration", time.Since(start),
			"status", status.Code(err).String(),
		)

		return resp, err
	}
}

type requestIDKey struct{}

func RequestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

func RequestIDUnary() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		id, err := generateRequestID()
		if err != nil {
			return nil, err
		}

		ctx = context.WithValue(ctx, requestIDKey{}, id)

		_ = grpc.SetHeader(ctx, metadata.Pairs("x-request-id", id))

		return handler(ctx, req)
	}
}

func generateRequestID() (string, error) {
	var b [16]byte

	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}

	return hex.EncodeToString(b[:]), nil
}

func RecoveryUnary(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(
					ctx,
					"panic recovered in grpc handler",
					"method", info.FullMethod,
					"request_id", RequestIDFromContext(ctx),
					"panic", recovered,
				)

				resp = nil
				err = status.Error(
					codes.Internal,
					"internal server error",
				)
			}
		}()

		return handler(ctx, req)
	}
}

const authorizationHeader = "authorization"

type AgentAuthenticator interface {
	GetAgentByCredentialHash(ctx context.Context, hash string) (repository.Agent, error)
}

func AuthenticationUnary(authenticator AgentAuthenticator, now func() time.Time) grpc.UnaryServerInterceptor {
	if now == nil {
		now = time.Now
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if authenticator == nil {
			return nil, status.Error(
				codes.Unavailable,
				"authentication service unavailable",
			)
		}

		credential, err := extractBearerCredential(ctx)
		if err != nil {
			return nil, status.Error(
				codes.Unauthenticated,
				"invalid authentication credentials",
			)
		}

		hash, err := agent.CredentialHash(credential)
		if err != nil {
			return nil, status.Error(
				codes.Unauthenticated,
				"invalid authentication credentials",
			)
		}

		agentbyHash, err := authenticator.GetAgentByCredentialHash(ctx, string(hash))
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return nil, status.Error(
					codes.Unauthenticated,
					"invalid authentication credentials",
				)
			}

			return nil, status.Error(
				codes.Unavailable,
				"authentication service unavailable",
			)
		}

		if agentbyHash.Status != repository.AgentStatusActive {
			return nil, status.Error(
				codes.Unauthenticated,
				"invalid authentication credentials",
			)
		}

		if !now().Before(agentbyHash.CredentialExpiresAt) {
			return nil, status.Error(codes.Unauthenticated, "unauthenticated")
		}

		ctx = agent.ContextWithPrincipal(ctx, agent.Principal{
			AgentID: agentbyHash.ID,
		})

		return handler(ctx, req)
	}
}

func extractBearerCredential(ctx context.Context) (string, error) {
	values := metadata.ValueFromIncomingContext(ctx, "authorization")

	if len(values) != 1 {
		return "", status.Error(codes.Unauthenticated, "unauthenticated")
	}

	parts := strings.Fields(values[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return "", status.Error(codes.Unauthenticated, "unauthenticated")
	}

	// if len(values) != 1 {
	// 	return "", errors.New("expected exactly one authorization header")
	// }

	// scheme, credential, found := strings.Cut(values[0], " ")
	// if !found || !strings.EqualFold(scheme, "Bearer") {
	// 	return "", errors.New("invalid authorization scheme")
	// }

	// if credential == "" || strings.ContainsAny(credential, " \t\r\n,") {
	// 	return "", errors.New("invalid bearer credential")
	// }

	return parts[1], nil
}
