package edge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/ashrixlabs/magnetar/internal/edge/config"
	"github.com/ashrixlabs/magnetar/internal/edge/state"
	// "github.com/ashrixlabs/magnetar/internal/agent/config"
	// "github.com/ashrixlabs/magnetar/internal/agent/state"
)

type Component interface {
	Run(ctx context.Context) error
}

type Components struct {
	Heartbeat Component
	Scanner   Component
	Uploader  Component
}

type Agent struct {
	config     *config.Config
	store      *state.Store
	components Components
	logger     *slog.Logger
}

func New(cfg *config.Config, store *state.Store, components Components, logger *slog.Logger) (*Agent, error) {
	if cfg == nil {
		return nil, errors.New("edge config is required")
	}

	if store == nil {
		return nil, errors.New("state store is required")
	}

	if logger == nil {
		return nil, errors.New("logger is required")
	}

	return &Agent{
		config:     cfg,
		store:      store,
		components: components,
		logger:     logger,
	}, nil
}

func (a *Agent) Run(parent context.Context) error {
	if parent == nil {
		return errors.New("parent context is required")
	}

	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	components := []struct {
		name string
		run  Component
	}{
		{"heartbeat", a.components.Heartbeat},
		{"scanner", a.components.Scanner},
		{"uploader", a.components.Uploader},
	}

	type componentResult struct {
		name string
		err  error
	}

	results := make(chan componentResult, len(components))

	var wg sync.WaitGroup
	active := 0

	for _, component := range components {
		if component.run == nil {
			continue
		}

		active++
		wg.Add(1)

		go func(name string, component Component) {
			defer wg.Done()

			a.logger.Info("starting component", "component", name)
			err := component.Run(ctx)
			if ctx.Err() == nil {
				if err == nil {
					err = errors.New("component stopped unexpectedly")
				}
				results <- componentResult{
					name: name,
					err:  err,
				}
				cancel()
			}
			a.logger.Info("component stopped", "component", name)
		}(component.name, component.run)
	}

	if active == 0 {
		return errors.New("no edge components configured")
	}

	done := make(chan struct{})

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case result := <-results:
		cancel()
		<-done
		return fmt.Errorf("component %s: %w", result.name, result.err)
	case <-parent.Done():
		cancel()
		<-done
		return nil
	case <-done:
		// All components stopped. If the parent wasn't cancelled,
		// at least one component terminated unexpectedly.
		select {
		case result := <-results:
			return fmt.Errorf(
				"component %s: %w",
				result.name,
				result.err,
			)
		default:
			return errors.New("all edge components stopped unexpectedly")
		}
	}
}
