package main

import (
	"context"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/rs/zerolog"
)

func main() {
	logger := newLogger()
	token := strings.TrimSpace(os.Getenv("BRIDGE_TOKEN"))
	bridge, err := newServer(token, newLibGMProtocol(logger), logger)
	if err != nil {
		logger.Fatal().Err(err).Msg("invalid bridge configuration")
	}
	cfg, err := loadListenConfig(defaultGetenv)
	if err != nil {
		logger.Fatal().Err(err).Msg("invalid listen configuration")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if cfg.exitOnStdinEOF {
		watchStdinEOF(ctx, os.Stdin, stop)
	}
	if cfg.parentPID > 0 {
		watchParentPID(ctx, cfg.parentPID, parentWatchPollInterval, isParentAlive, stop)
	}

	if err := runServer(ctx, bridge, cfg, logger, nil); err != nil {
		logger.Fatal().Err(err).Msg("bridge stopped")
	}
}

func newLogger() zerolog.Logger {
	level, err := zerolog.ParseLevel(strings.ToLower(strings.TrimSpace(os.Getenv("LOG_LEVEL"))))
	if err != nil || level == zerolog.NoLevel {
		level = zerolog.InfoLevel
	}
	zerolog.SetGlobalLevel(level)
	return zerolog.New(os.Stdout).With().Timestamp().Str("service", "google-messages-bridge").Logger()
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
