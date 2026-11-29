package grpc

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"time"

	pb "github.com/ashrixlabs/magnetar/proto/gen"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

type Server struct {
	logger *slog.Logger
	server *grpc.Server
}

func New(logger *slog.Logger, agentService AgentAuthenticator, management *ManagementHandler, ingestion *IngestionHandler) *Server {

	srv := grpc.NewServer(
		// Maximum for the transport, but on application we'll reduce it
		grpc.MaxRecvMsgSize(8*1024*1024),
		grpc.MaxSendMsgSize(8*1024*1024),


		grpc.ChainUnaryInterceptor(
			RequestIDUnary(),
			RecoveryUnary(logger),
			LoggingUnary(logger),
			AuthenticationUnary(agentService, time.Now),
		),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     15 * time.Minute,
			MaxConnectionAge:      30 * time.Minute,
			MaxConnectionAgeGrace: 5 * time.Minute,
			Time:                  2 * time.Hour,
			Timeout:               20 * time.Second,
		}),
	)

	pb.RegisterManagementServiceServer(srv, management)

	pb.RegisterIngestionServiceServer(srv, ingestion)

	return &Server{
		logger: logger,
		server: srv,
	}
}

func (s *Server) Serve(listener net.Listener) error {
    if listener == nil {
        return errors.New("grpc listener is nil")
    }

    s.logger.Info(
        "grpc server listening",
        "address", listener.Addr().String(),
    )

    return s.server.Serve(listener)
}

func (s *Server) GracefulStop(ctx context.Context) error {
	done := make(chan struct{})

	go func() {
		s.server.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		return nil

	case <-ctx.Done():
		s.server.Stop()
		return ctx.Err()
	}
}

func (s *Server) Stop() {
	s.server.Stop()
}
