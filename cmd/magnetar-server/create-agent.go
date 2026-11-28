package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

func runCreateAgent(args []string) error {
	fs := flag.NewFlagSet("create-agent", flag.ContinueOnError)

	configPath := fs.String(
		"config",
		"configs/magnetar.yaml",
		"path to Magnetar server configuration",
	)

	name := fs.String("name", "", "agent name")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	if strings.TrimSpace(*name) == "" {
		return fmt.Errorf("--name is required")
	}

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	issuer, cleanup, err := newCredentialIssuer(ctx, cfg)
	if err != nil {
		return err
	}
	defer cleanup()

	issued, err := issuer.Create(ctx, *name)
	if err != nil {
		return err
	}

	fmt.Printf("Agent created successfully\n")
	fmt.Printf("Agent ID: %s\n", issued.ID)
	fmt.Printf("Name: %s\n", issued.Name)
	fmt.Printf("Expires at: %s\n", issued.CredentialExpiresAt.Format(time.RFC3339))
	fmt.Printf("\nCredential (copy it now; it will not be shown again):\n%s\n",
		issued.CredentialText)

	return nil
}

func newCredentialIssuer(ctx context.Context, cfg config.Config) (*agent.AgentService, func(), error) {
	// Initialize DB and migrations
	db, err := database.InitializeDBAndMigration(ctx, cfg.Database, slog.Default())

	if err != nil {
		return &agent.AgentService{}, db.Close, fmt.Errorf("initialize DB/Migration: %w", err)
	}

	// Repositories
	repositories, err := repository.NewRepositories(db)
	if err != nil {
		db.Close()
		return &agent.AgentService{}, db.Close, fmt.Errorf("initialize repositories: %w", err)
	}

	// Initialize the Services
	agentService := agent.NewAgentService(repositories.Agents, cfg.Agent)

	return agentService, db.Close, nil
}
