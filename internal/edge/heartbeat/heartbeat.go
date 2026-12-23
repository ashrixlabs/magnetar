package heartbeat

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"time"

	"github.com/ashrixlabs/magnetar/internal/edge/state"
	"github.com/ashrixlabs/magnetar/internal/edge/transport"
)

type ManagementClient interface {
	Heartbeat(ctx context.Context, revision int64) (transport.HeartbeatReply, error)
	GetConfiguration(ctx context.Context, revision int64) (state.AgentConfiguration, error)
}

type RuntimeConfiguration interface {
	Current(ctx context.Context) (state.AgentConfiguration, error)
	Update(ctx context.Context, cfg state.AgentConfiguration) error
}

type Config struct {
	Interval       time.Duration
	RPCTimeout     time.Duration
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

type Heartbeat struct {
	client  ManagementClient
	runtime RuntimeConfiguration
	cfg     Config
	logger  *slog.Logger
}

func New(
	client ManagementClient,
	runtime RuntimeConfiguration,
	cfg Config,
	logger *slog.Logger,
) (*Heartbeat, error) {
	if client == nil {
		return nil, errors.New("heartbeat management client is required")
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
	// Read the configuration currently being used by the application.
	current, err := h.runtime.Current(parent)
	if err != nil {
		return fmt.Errorf("read runtime configuration: %w", err)
	}

	if current.Revision < 0 {
		return fmt.Errorf(
			"invalid local configuration revision %d",
			current.Revision,
		)
	}

	ctx, cancel := context.WithTimeout(parent, h.cfg.RPCTimeout)
	defer cancel()

	reply, err := h.client.Heartbeat(ctx, current.Revision)
	if err != nil {
		return fmt.Errorf("send heartbeat: %w", err)
	}
	serverRevision := reply.LatestConfigRevision

	h.logger.Info(
		"heartbeat acknowledged",
		"local_revision", current.Revision,
		"server_revision", reply.LatestConfigRevision,
	)

	if serverRevision < 0 {
		return fmt.Errorf(
			"server returned invalid configuration revision %d",
			serverRevision,
		)
	}

	if serverRevision < current.Revision {
		return fmt.Errorf(
			"server configuration revision is behind edge: server=%d edge=%d",
			serverRevision,
			current.Revision,
		)
	}

	if serverRevision == current.Revision {
		h.logger.Debug(
			"heartbeat acknowledged",
			"revision", current.Revision,
		)
		return nil
	}

	// The server has a newer configuration. Fetch its full snapshot.
	fetchCtx, cancelFetch := context.WithTimeout(parent, h.cfg.RPCTimeout)
	cfg, err := h.client.GetConfiguration(fetchCtx, current.Revision)
	cancelFetch()

	if err != nil {
		return fmt.Errorf("fetch server configuration: %w", err)
	}

	if cfg.Revision < serverRevision {
		return fmt.Errorf(
			"server returned configuration revision %d, expected at least %d",
			cfg.Revision,
			serverRevision,
		)
	}

	if cfg.Revision <= current.Revision {
		return fmt.Errorf(
			"server returned non-newer configuration: local=%d returned=%d",
			current.Revision,
			cfg.Revision,
		)
	}

	// RuntimeConfig owns validation, persistence and publication.
	if err := h.runtime.Update(parent, cfg); err != nil {
		return fmt.Errorf(
			"apply server configuration revision %d: %w",
			cfg.Revision,
			err,
		)
	}

	h.logger.Info(
		"server configuration updated",
		"previous_revision", current.Revision,
		"new_revision", cfg.Revision,
		"source_count", len(cfg.Sources),
	)

	return nil
}

func nextBackoff(current, maximum time.Duration) time.Duration {
	if current >= maximum || current > maximum-current {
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
