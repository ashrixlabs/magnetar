package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/repository"
)

var ErrKnownRevisionAhead = errors.New("known configuration revision is ahead of assigned revision")

type HeartbeatResult struct {
	ServerTime           time.Time
	LatestConfigRevision int64
}

type ConfigResult struct {
	Revision    int64
	Config      json.RawMessage
	UpdatedAt   time.Time
	NotModified bool
}

type AgentRepository interface {
	UpdateLastSeen(ctx context.Context, agentID string, at time.Time) error
}

type AgentConfigRepository interface {
	GetLatest(ctx context.Context, agentID string) (repository.AgentConfig, error)
	UpdateAppliedRevision(ctx context.Context, agentID string, appliedRevision int64) error
	CreateRevision(ctx context.Context, agentID string, config json.RawMessage) (repository.AgentConfig, error)
}

type Service struct {
	configs AgentConfigRepository
	agents  AgentRepository
	now     func() time.Time
}

const maxConfigSize = 1 << 20 // 1 MiB

func NewService(agents AgentRepository, configs AgentConfigRepository) *Service {

	return &Service{
		agents:  agents,
		configs: configs,
		now:     time.Now,
	}
}

// Heartbeat records agent liveness and returns the currently assigned
// configuration revision.
func (s *Service) Heartbeat(ctx context.Context, agentID string, appliedRevision int64) (HeartbeatResult, error) {
	if agentID == "" {
		return HeartbeatResult{}, errors.New("agent ID cannot be empty")
	}

	now := s.now().UTC()

	if err := s.agents.UpdateLastSeen(ctx, agentID, now); err != nil {
		return HeartbeatResult{}, fmt.Errorf(
			"update agent last seen: %w", err,
		)
	}

	if err := s.configs.UpdateAppliedRevision(ctx, agentID, appliedRevision); err != nil {
		return HeartbeatResult{}, fmt.Errorf("update agent revision: %v", err)
	}

	config, err := s.configs.GetLatest(ctx, agentID)
	if err != nil {
		return HeartbeatResult{}, fmt.Errorf(
			"get current agent config: %w", err,
		)
	}

	return HeartbeatResult{
		ServerTime:           now,
		LatestConfigRevision: config.Revision,
	}, nil
}

// GetConfig returns the assigned snapshot unless the agent already
// has the requested revision.
func (s *Service) GetConfig(ctx context.Context, agentID string, knownRevision int64) (ConfigResult, error) {
	if agentID == "" {
		return ConfigResult{}, errors.New("agent ID cannot be empty")
	}
	if knownRevision < 0 {
		return ConfigResult{}, errors.New(
			"known config revision cannot be negative",
		)
	}

	current, err := s.configs.GetLatest(ctx, agentID)
	if err != nil {
		return ConfigResult{}, fmt.Errorf(
			"get current agent config: %w", err,
		)
	}

	if knownRevision == current.Revision {
		return ConfigResult{
			Revision:    current.Revision,
			NotModified: true,
		}, nil
	}

	// A client claiming a revision newer than the server's assigned
	// revision must not cause the server to return an older snapshot.
	if knownRevision > current.Revision {
		return ConfigResult{}, ErrKnownRevisionAhead
	}

	return ConfigResult{
		Revision:  current.Revision,
		Config:    current.Config,
		UpdatedAt: current.CreatedAt,
	}, nil
}

// SetConfig creates and assigns a complete configuration snapshot.
// This is intended for trusted operator-side application code.
func (s *Service) SetConfig(ctx context.Context, agentID string, config json.RawMessage) (repository.AgentConfig, error) {
	if agentID == "" {
		return repository.AgentConfig{}, errors.New(
			"agent ID cannot be empty",
		)
	}

	if len(config) == 0 || len(config) > maxConfigSize {
		return repository.AgentConfig{}, fmt.Errorf(
			"configuration size must be between 1 and %d bytes",
			maxConfigSize,
		)
	}

	if !json.Valid(config) {
		return repository.AgentConfig{}, errors.New(
			"invalid configuration JSON",
		)
	}

	var object map[string]json.RawMessage
	if err := json.Unmarshal(config, &object); err != nil || object == nil {
		return repository.AgentConfig{}, errors.New(
			"configuration must be a JSON object",
		)
	}

	result, err := s.configs.CreateRevision(ctx, agentID, config)
	if err != nil {
		return repository.AgentConfig{}, fmt.Errorf(
			"create agent config revision: %w", err,
		)
	}

	return result, nil
}
