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
	Transport Component
	Heartbeat Component
	Scanner   Component
	Uploader  Component
}

type Agent struct {
	config *config.Config
	store  *state.Store

	components Components
	logger     *slog.Logger
}

func New(
	cfg *config.Config,
	store *state.Store,
	components Components,
	logger *slog.Logger,
) (*Agent, error) {
	if cfg == nil {
		return nil, errors.New("agent config is required")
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
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	components := []struct {
		name string
		run  Component
	}{
		{"transport", a.components.Transport},
		{"heartbeat", a.components.Heartbeat},
		{"scanner", a.components.Scanner},
		{"uploader", a.components.Uploader},
	}

	errCh := make(chan error, len(components))

	var wg sync.WaitGroup

	for _, component := range components {
		if component.run == nil {
			continue
		}

		wg.Add(1)

		go func(name string, component Component) {
			defer wg.Done()

			a.logger.Info("starting component", "component", name)

			if err := component.Run(ctx); err != nil &&
				!errors.Is(err, context.Canceled) {
				errCh <- fmt.Errorf("%s: %w", name, err)
				cancel()
			}

			a.logger.Info("component stopped", "component", name)
		}(component.name, component.run)
	}

	done := make(chan struct{})

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case err := <-errCh:
		cancel()
		<-done
		return err

	case <-parent.Done():
		cancel()
		<-done
		return nil
	}
}




// package agent

// import (
// 	"context"
// 	"log/slog"
// )

// // Placeholder is temporary infrastructure for components
// // that have not yet been implemented.
// type Placeholder struct {
// 	name   string
// 	logger *slog.Logger
// }

// func NewPlaceholder(name string, logger *slog.Logger) *Placeholder {
// 	return &Placeholder{
// 		name:   name,
// 		logger: logger,
// 	}
// }

// func (p *Placeholder) Run(ctx context.Context) error {
// 	p.logger.Info(
// 		"component initialized; implementation pending",
// 		"component", p.name,
// 	)

// 	<-ctx.Done()

// 	return ctx.Err()
// }
