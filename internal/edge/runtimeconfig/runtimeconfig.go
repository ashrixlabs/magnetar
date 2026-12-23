package runtimeconfig

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/ashrixlabs/magnetar/internal/edge/state"
)

type ConfigurationStore interface {
	ListSources(ctx context.Context) ([]state.Source, error)
	ApplyConfiguration(ctx context.Context, cfg state.AgentConfiguration) error
	GetMetadata(ctx context.Context, key string) (string, error)
}

type RuntimeConfig struct {
	store   ConfigurationStore
	current atomic.Pointer[state.AgentConfiguration]
	mu      sync.Mutex
}

func NewRuntimeConfig(
	ctx context.Context,
	store ConfigurationStore,
) (*RuntimeConfig, error) {
	if ctx == nil {
		return nil, errors.New("runtime configuration context is required")
	}
	if store == nil {
		return nil, errors.New("runtime configuration store is required")
	}

	r := &RuntimeConfig{
		store: store,
	}

	if err := r.Reload(ctx); err != nil {
		return nil, fmt.Errorf("initialize runtime configuration: %w", err)
	}

	return r, nil
}

func (r *RuntimeConfig) Current(ctx context.Context) (state.AgentConfiguration, error) {
	if ctx == nil {
		return state.AgentConfiguration{}, errors.New("context cannot be nil")
	}

	current := r.current.Load()
	if current == nil {
		return state.AgentConfiguration{}, errors.New("runtime configuration not initialized")
	}

	return cloneConfiguration(*current), nil
}

func (r *RuntimeConfig) CurrentRevision(ctx context.Context) (int64, error) {
	cfg, err := r.Current(ctx)
	if err != nil {
		return 0, err
	}

	return cfg.Revision, nil
}

func (r *RuntimeConfig) CurrentSources(ctx context.Context) ([]state.Source, error) {
	cfg, err := r.Current(ctx)
	if err != nil {
		return nil, err
	}

	return cfg.Sources, nil
}

// Update persists the new configuration before publishing it to readers.
func (r *RuntimeConfig) Update(ctx context.Context, cfg state.AgentConfiguration) error {
	if ctx == nil {
		return errors.New("context cannot be nil")
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	current := r.current.Load()
	if current != nil {
		if cfg.Revision < current.Revision {
			return state.ErrStaleRevision
		}

		if cfg.Revision == current.Revision {
			// Same revision is an immutable snapshot. Do not silently
			// accept different contents for the same revision.
			return nil
		}
	}

	if err := r.store.ApplyConfiguration(ctx, cfg); err != nil {
		return fmt.Errorf("persist runtime configuration: %w", err)
	}

	next := cloneConfiguration(cfg)
	r.current.Store(&next)

	return nil
}

// Reload reconstructs the in-memory configuration from the committed database.
func (r *RuntimeConfig) Reload(ctx context.Context) error {
	if ctx == nil {
		return errors.New("context cannot be nil")
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	sources, err := r.store.ListSources(ctx)
	if err != nil {
		return fmt.Errorf("load configuration snapshot: %w", err)
	}

	var revisionInt64 int64

	revision, err := r.store.GetMetadata(ctx, state.ConfigRevisionKey)
	if err != nil {
		if !errors.Is(err, state.ErrNotFound) {
			return fmt.Errorf("load configuration snapshot: %w", err)
		}
		// No configuration yet: revisionInt64 stays 0.
	} else if revision != "" {
		revisionInt64, err = strconv.ParseInt(revision, 10, 64)
		if err != nil {
			return fmt.Errorf("load configuration snapshot: %w", err)
		}
	}

	current := r.current.Load()
	if current != nil && revisionInt64 < current.Revision {
		return fmt.Errorf(
			"configuration revision regression: runtime=%d database=%d",
			current.Revision,
			revisionInt64,
		)
	}

	next := cloneConfiguration(
		state.AgentConfiguration{
			Sources:  sources,
			Revision: revisionInt64,
		},
	)
	r.current.Store(&next)

	return nil
}

func (r *RuntimeConfig) Revision() int64 {
    current := r.current.Load()
    if current == nil {
        return 0
    }

    return current.Revision
}

func (r *RuntimeConfig) ListSources() []state.Source {
    current := r.current.Load()
    if current == nil {
        return nil
    }

    return cloneConfiguration(*current).Sources
}
func (r *RuntimeConfig) EnabledSourcesCount() int {
	count := 0
	for _, source := range r.current.Load().Sources {
		if source.Enabled {
			count++
		}
	}
	return count
}

func cloneConfiguration(cfg state.AgentConfiguration) state.AgentConfiguration {
	sources := make([]state.Source, len(cfg.Sources))
	copy(sources, cfg.Sources)
	cfg.Sources = sources
	return cfg
}
