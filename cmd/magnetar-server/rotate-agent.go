package main

import (
	"context"
	"flag"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/config"
)


func runRotateAgent(args []string) error {
    fs := flag.NewFlagSet("rotate-agent", flag.ContinueOnError)

    configPath := fs.String(
        "config",
        "configs/magnetar.yaml",
        "path to Magnetar server configuration",
    )

    agentID := fs.String("id", "", "agent ID")

    if err := fs.Parse(args); err != nil {
        return err
    }

    if fs.NArg() != 0 {
        return fmt.Errorf("unexpected arguments: %v", fs.Args())
    }

    if *agentID == "" {
        return fmt.Errorf("--id is required")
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

    credential, err := issuer.Rotate(ctx, *agentID)
    if err != nil {
        return err
    }

    fmt.Printf("Credential rotated successfully\n")
    fmt.Printf("Agent ID: %s\n", *agentID)
    fmt.Printf("\nNew credential (copy it now; it will not be shown again):\n%s\n",
        credential)

    fmt.Printf("\nThe previous credential is now invalid.\n")
    fmt.Printf("Manually update the agent's credential configuration and restart it.\n")

    return nil
}
