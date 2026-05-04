package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"backuphub/internal/config"
	"backuphub/internal/master"
	"backuphub/internal/slaver"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch os.Args[1] {
	case "master":
		if err := runMaster(ctx, logger, os.Args[2:]); err != nil {
			logger.Error("master exited", "error", err)
			os.Exit(1)
		}
	case "slaver":
		if err := runSlaver(ctx, logger, os.Args[2:]); err != nil {
			logger.Error("slaver exited", "error", err)
			os.Exit(1)
		}
	default:
		usage()
		os.Exit(2)
	}
}

func runMaster(ctx context.Context, logger *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("master", flag.ExitOnError)
	configPath := fs.String("config", "master.yaml", "path to master config file")
	once := fs.Bool("once", false, "run one backup job and exit")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadMaster(*configPath)
	if err != nil {
		return err
	}

	runner := master.NewRunner(cfg, logger)
	if *once {
		_, err := runner.RunOnce(ctx)
		return err
	}
	if cfg.Metrics.Enabled {
		return runMasterServices(ctx, runner)
	}
	if err := runner.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

func runMasterServices(ctx context.Context, runner *master.Runner) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, 2)
	go func() {
		errCh <- runner.RunMetrics(ctx)
	}()
	go func() {
		errCh <- runner.Run(ctx)
	}()

	err := <-errCh
	cancel()
	secondErr := <-errCh
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	if secondErr != nil && !errors.Is(secondErr, context.Canceled) {
		return secondErr
	}
	return nil
}

func runSlaver(ctx context.Context, logger *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("slaver", flag.ExitOnError)
	configPath := fs.String("config", "slaver.yaml", "path to slaver config file")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadSlaver(*configPath)
	if err != nil {
		return err
	}

	server := slaver.NewServer(cfg, logger)
	if err := server.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

func usage() {
	fmt.Fprintf(os.Stderr, "Usage:\n")
	fmt.Fprintf(os.Stderr, "  backuphub master --config master.yaml [--once]\n")
	fmt.Fprintf(os.Stderr, "  backuphub slaver --config slaver.yaml\n")
}
