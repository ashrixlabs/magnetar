package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		printUsage()
		return errors.New("subcommand required")
	}

	switch args[0] {
	case "create-agent":
		return runCreateAgent(args[1:])
	case "rotate-agent":
		return runRotateAgent(args[1:])
	case "start":
		return runServer(args[1:])
	case "help", "-h", "--help":
		printUsage()
		return nil
	default:
		printUsage()
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, `usage: magnetar-server <subcommand> [flags] [args]
subcommands:
	start Start the server (--config)
	create-agent  Create and generate an agent (--config, --name)
	rotate-agent  Rotate the credential of an agent (--config, --id)
	`)
}
