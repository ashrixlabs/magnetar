package heartbeat

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"time"

	"github.com/ashrixlabs/magnetar/internal/edge/transport"
)

type ManagementClient interface {
	Heartbeat(ctx context.Context, revision int64) (transport.HeartbeatReply, error)
}

type RevisionStore interface {
	GetConfigRevision(ctx context.Context) (int64, error)
	UpdateLocalRevision(ctx context.Context, revision int64) error
}

type ConfigSynchronizer interface {
	Sync(ctx context.Context, expectedRevision int64) (bool, error)
}

type RuntimeReloader interface {
	Reload(ctx context.Context) error
}

type Config struct {
	Interval       time.Duration
	RPCTimeout     time.Duration
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

type Heartbeat struct {
	client  ManagementClient
	store   RevisionStore
	syncer  ConfigSynchronizer
	runtime RuntimeReloader
	cfg     Config
	logger  *slog.Logger
}

func New(
	client ManagementClient,
	store RevisionStore,
	syncer ConfigSynchronizer,
	runtime RuntimeReloader,
	cfg Config,
	logger *slog.Logger,
) (*Heartbeat, error) {
	if client == nil {
		return nil, errors.New("heartbeat management client is required")
	}
	if store == nil {
		return nil, errors.New("heartbeat revision store is required")
	}
	if syncer == nil {
		return nil, errors.New("configuration synchronizer is required")
	}
	if runtime == nil {
		return nil, errors.New("runtime configuration reloader is required")
	}
	if cfg.Interval <= 0 {
		return nil, errors.New("heartbeat interval must be positive")
	}
	if cfg.RPCTimeout <= 0 {
		return nil, errors.New("heartbeat RPC timeout must be positive")
	}
	if cfg.InitialBackoff <= 0 {
		return nil, errors.New("initial heartbeat backoff must be positive")
	}
	if cfg.MaxBackoff < cfg.InitialBackoff {
		return nil, errors.New("maximum heartbeat backoff must be >= initial backoff")
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Heartbeat{
		client:  client,
		store:   store,
		syncer:  syncer,
		runtime: runtime,
		cfg:     cfg,
		logger:  logger,
	}, nil
}

func (h *Heartbeat) Run(ctx context.Context) error {
	h.logger.Info(
		"heartbeat component started",
		"interval", h.cfg.Interval,
	)
	defer h.logger.Info("heartbeat component stopped")

	timer := time.NewTimer(0)
	defer timer.Stop()

	backoff := h.cfg.InitialBackoff

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}

		if err := h.send(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}

			h.logger.Warn(
				"heartbeat cycle failed",
				"error", err,
				"retry_in", backoff,
			)

			timer.Reset(withJitter(backoff))
			backoff = nextBackoff(backoff, h.cfg.MaxBackoff)
			continue
		}

		backoff = h.cfg.InitialBackoff
		timer.Reset(h.cfg.Interval)
	}
}

func (h *Heartbeat) send(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, h.cfg.RPCTimeout)
	defer cancel()

	localRevision, err := h.store.GetConfigRevision(ctx)
	if err != nil {
		return fmt.Errorf(
			"read local configuration revision: %w", err,
		)
	}

	reply, err := h.client.Heartbeat(ctx, localRevision)
	if err != nil {
		return fmt.Errorf("send heartbeat: %w", err)
	}

	h.logger.Debug(
		"heartbeat acknowledged",
		"local_revision", localRevision,
		"server_revision", reply.LatestConfigRevision,
	)

	if reply.LatestConfigRevision < localRevision {
		return fmt.Errorf(
			"server configuration revision %d is behind local applied revision %d",
			reply.LatestConfigRevision,
			localRevision,
		)
	}

	if reply.LatestConfigRevision > localRevision {
		h.logger.Info(
			"new server configuration detected",
			"local_revision", localRevision,
			"server_revision", reply.LatestConfigRevision,
		)

		if _, err := h.syncer.Sync(ctx, reply.LatestConfigRevision); err != nil {
			return fmt.Errorf("synchronize configuration: %w", err)
		}
	}

	// Always check runtime state against the committed SQLite state.
	// Reload must be a no-op when runtime is already current.
	if err := h.runtime.Reload(ctx); err != nil {
		return fmt.Errorf("reload runtime configuration: %w", err)
	}

	appliedRevision, err := h.store.GetConfigRevision(ctx)
	if err != nil {
		return fmt.Errorf("read applied configuration revision: %w", err)
	}

	h.logger.Debug(
		"heartbeat cycle completed",
		"applied_revision", appliedRevision,
		"server_revision", reply.LatestConfigRevision,
	)

	return nil

}

func nextBackoff(current, maximum time.Duration) time.Duration {
	if current >= maximum-current {
		return maximum
	}
	return current * 2
}

func withJitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}

	factor := 0.8 + rand.Float64()*0.4
	return time.Duration(float64(d) * factor)
}
