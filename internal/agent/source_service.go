package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

type SourceRepository interface {
	Create(ctx context.Context, params CreateSourceParams) error
	GetByID(ctx context.Context, id string) (Source, error)
	List(ctx context.Context, filter ListSourcesFilter) (ListSourcesResult, error)
	ListByAgent(ctx context.Context, agentID string) ([]Source, error)
	Update(ctx context.Context, params UpdateSourceParams) (Source, error)
	ToggleEnabled(ctx context.Context, id string, enabled bool) error
	Delete(ctx context.Context, id string) error
}

type AgentConfigRepoForSources interface {
	CreateRevision(ctx context.Context, agentID string, config json.RawMessage) (AgentConfig, error)
}

var ErrInvalidSourceConfig = errors.New("invalid source configuration")

type SourceService struct {
	sources      SourceRepository
	agents       AgentRepository
	agentConfigs AgentConfigRepoForSources
}

func NewSourceService(sources SourceRepository, agents AgentRepository, agentConfigs AgentConfigRepoForSources) *SourceService {
	return &SourceService{
		sources:      sources,
		agentConfigs: agentConfigs,
		agents:       agents,
	}
}

func (s *SourceService) Create(ctx context.Context, params CreateSourceParams) (Source, error) {
	if _, err := uuid.Parse(params.AgentID); err != nil {
		return Source{}, fmt.Errorf("%w: invalid agent_id", ErrInvalidSourceConfig)
	}
	params.Name = strings.TrimSpace(params.Name)
	params.RootPathLabel = strings.TrimSpace(params.RootPathLabel)
	if params.Name == "" {
		return Source{}, fmt.Errorf("%w: name is required", ErrInvalidSourceConfig)
	}
	if params.RootPathLabel == "" {
		return Source{}, fmt.Errorf("%w: root_path_label is required", ErrInvalidSourceConfig)
	}
	if params.ScanIntervalSec <= 0 {
		return Source{}, fmt.Errorf("%w: scan_interval_sec must be positive", ErrInvalidSourceConfig)
	}
	if params.MaxFileBytes <= 0 {
		return Source{}, fmt.Errorf("%w: max_file_bytes must be positive", ErrInvalidSourceConfig)
	}

	if _, err := s.agents.GetByID(ctx, params.AgentID); err != nil {
		return Source{}, err
	}

	if params.ID == "" {
		params.ID = uuid.NewString()
	} else if _, err := uuid.Parse(params.ID); err != nil {
		return Source{}, fmt.Errorf("%w: invalid source id", ErrInvalidSourceConfig)
	}

	if err := s.sources.Create(ctx, params); err != nil {
		return Source{}, err
	}

	// Get Sources by agent
	sources, err := s.sources.ListByAgent(ctx, params.AgentID)
	if err != nil {
		return Source{}, err
	}

	newConfig := map[string]any{
		"sources": sources,
	}
	configJSON, err := json.Marshal(newConfig)
	if err != nil {
		return Source{}, err
	}

	// Create new agent config
	_, err = s.agentConfigs.CreateRevision(ctx, params.AgentID, configJSON)
	if err != nil {
		return Source{}, err
	}

	return s.sources.GetByID(ctx, params.ID)
}

func (s *SourceService) GetByID(ctx context.Context, id string) (Source, error) {
	if _, err := uuid.Parse(id); err != nil {
		return Source{}, fmt.Errorf("%w: invalid source_id", ErrInvalidSourceConfig)
	}
	return s.sources.GetByID(ctx, id)
}

func (s *SourceService) List(ctx context.Context, filter ListSourcesFilter) (ListSourcesResult, error) {
	if filter.AgentID != "" {
		if _, err := uuid.Parse(filter.AgentID); err != nil {
			return ListSourcesResult{}, fmt.Errorf("%w: invalid agent_id", ErrInvalidSourceConfig)
		}
	}
	return s.sources.List(ctx, filter)
}

func (s *SourceService) ListByAgent(ctx context.Context, agentID string) ([]Source, error) {
	if _, err := uuid.Parse(agentID); err != nil {
		return nil, fmt.Errorf("%w: invalid agent_id", ErrInvalidSourceConfig)
	}
	return s.sources.ListByAgent(ctx, agentID)
}

func (s *SourceService) Update(ctx context.Context, params UpdateSourceParams) (Source, error) {
	if _, err := uuid.Parse(params.ID); err != nil {
		return Source{}, fmt.Errorf("%w: invalid source_id", ErrInvalidSourceConfig)
	}
	if params.Name != nil {
		trimmed := strings.TrimSpace(*params.Name)
		if trimmed == "" {
			return Source{}, fmt.Errorf("%w: name cannot be empty", ErrInvalidSourceConfig)
		}
		params.Name = &trimmed
	}
	if params.RootPathLabel != nil {
		trimmed := strings.TrimSpace(*params.RootPathLabel)
		if trimmed == "" {
			return Source{}, fmt.Errorf("%w: root_path_label cannot be empty", ErrInvalidSourceConfig)
		}
		params.RootPathLabel = &trimmed
	}
	if params.ScanIntervalSec != nil && *params.ScanIntervalSec <= 0 {
		return Source{}, fmt.Errorf("%w: scan_interval_sec must be positive", ErrInvalidSourceConfig)
	}
	if params.MaxFileBytes != nil && *params.MaxFileBytes <= 0 {
		return Source{}, fmt.Errorf("%w: max_file_bytes must be positive", ErrInvalidSourceConfig)
	}

	// Update the source
	updatedSource, err := s.sources.Update(ctx, params)
	if err != nil {
		return Source{}, err
	}

	// Get all the sources for the agent
	sources, err := s.sources.ListByAgent(ctx, updatedSource.AgentID)
	if err != nil {
		return Source{}, err
	}

	// Create new config
	newConfig := map[string]any{
		"sources": sources,
	}
	configJSON, err := json.Marshal(newConfig)
	if err != nil {
		return Source{}, err
	}

	// Create new agent config
	_, err = s.agentConfigs.CreateRevision(ctx, updatedSource.AgentID, configJSON)
	if err != nil {
		return Source{}, err
	}

	return updatedSource, nil
}

func (s *SourceService) Delete(ctx context.Context, id string) error {
	if _, err := uuid.Parse(id); err != nil {
		return fmt.Errorf("%w: invalid source_id", ErrInvalidSourceConfig)
	}

	// Get source to get the agent_id
	source, err := s.sources.GetByID(ctx, id)
	if err != nil {
		return err
	}

	if err := s.sources.Delete(ctx, id); err != nil {
		return err
	}

	// Get all the sources for the agent
	sources, err := s.sources.ListByAgent(ctx, source.AgentID)
	if err != nil {
		return err
	}

	// Create new config
	newConfig := map[string]any{
		"sources": sources,
	}
	configJSON, err := json.Marshal(newConfig)
	if err != nil {
		return err
	}

	// Create new agent config
	_, err = s.agentConfigs.CreateRevision(ctx, source.AgentID, configJSON)
	if err != nil {
		return err
	}

	return nil
}
