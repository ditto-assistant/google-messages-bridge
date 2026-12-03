package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
)

const (
	defaultListenPort       = "8080"
	parentWatchPollInterval = 2 * time.Second
)

var shutdownGraceTimeout = 5 * time.Second

type listenConfig struct {
	bindHost       string
	port           string
	exitOnStdinEOF bool
	parentPID      int
}

func loadListenConfig(getenv func(string) string) (listenConfig, error) {
	cfg := listenConfig{
		bindHost: strings.TrimSpace(getenv("BIND_HOST")),
		port:     strings.TrimSpace(getenv("PORT")),
	}
	if cfg.port == "" {
		cfg.port = defaultListenPort
	}
	portNum, err := strconv.Atoi(cfg.port)
	if err != nil || portNum < 0 || portNum > 65535 {
		return listenConfig{}, fmt.Errorf("PORT must be an integer between 0 and 65535")
	}

	stdinEOF := strings.ToLower(strings.TrimSpace(getenv("BRIDGE_EXIT_ON_STDIN_EOF")))
	switch stdinEOF {
	case "", "0", "false", "no":
		cfg.exitOnStdinEOF = false
	case "1", "true", "yes":
		cfg.exitOnStdinEOF = true
	default:
		return listenConfig{}, fmt.Errorf("BRIDGE_EXIT_ON_STDIN_EOF must be a boolean")
	}

	if rawPPID := strings.TrimSpace(getenv("BRIDGE_PARENT_PID")); rawPPID != "" {
		ppid, err := strconv.Atoi(rawPPID)
		if err != nil || ppid <= 1 {
			return listenConfig{}, fmt.Errorf("BRIDGE_PARENT_PID must be an integer greater than 1")
		}
		cfg.parentPID = ppid
	}

	return cfg, nil
}

// Close terminates all active pairing flows and cached Google Messages sessions
// and prevents late in-flight handlers from inserting new resources after shutdown.
func (s *server) Close() {
	s.stopOnce.Do(func() {
		if s.stopCh != nil {
			close(s.stopCh)
		}
	})
	s.flowsMu.Lock()
	s.flowsClosed = true
	flows := make([]*pairFlow, 0, len(s.flows))
	for id, flow := range s.flows {
		flows = append(flows, flow)
		delete(s.flows, id)
	}
	s.flowsMu.Unlock()
	for _, flow := range flows {
		if flow != nil && flow.pairing != nil {
			flow.pairing.Close()
		}
	}

	s.sessionsMu.Lock()
	s.sessionsClosed = true
	sessions := make([]*managedSession, 0, len(s.sessions))
	for key, managed := range s.sessions {
		sessions = append(sessions, managed)
		delete(s.sessions, key)
	}
	s.sessionsMu.Unlock()
	for _, managed := range sessions {
		if managed != nil && managed.session != nil {
			managed.session.Close()
		}
	}
}

// watchStdinEOF cancels ctx when stdin reaches EOF or errors, ensuring a
// desktop-managed sidecar exits cleanly if the parent process dies.
func watchStdinEOF(ctx context.Context, r io.Reader, cancel context.CancelFunc) {
	if r == nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 256)
		for {
			_, err := r.Read(buf)
			if err != nil {
				cancel()
				return
			}
			select {
			case <-ctx.Done():
				return
			default:
			}
		}
	}()
}

// watchParentPID monitors parent process liveness and cancels ctx if the parent
// exits or reparents away. When alive is nil, it uses the OS-native handle/ppid
// monitor opened once at startup (preventing PID-reuse races on Windows).
func watchParentPID(
	ctx context.Context,
	expectedPPID int,
	interval time.Duration,
	alive func(int) bool,
	cancel context.CancelFunc,
) {
	if expectedPPID <= 1 {
		return
	}
	if interval <= 0 {
		interval = parentWatchPollInterval
	}
	var check func() bool
	closeCheck := func() {}
	if alive != nil {
		check = func() bool { return alive(expectedPPID) }
	} else {
		check, closeCheck = openParentLivenessCheck(expectedPPID)
	}
	if !check() {
		closeCheck()
		cancel()
		return
	}
	go func() {
		defer closeCheck()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !check() {
					cancel()
					return
				}
			}
		}
	}()
}

func runServer(
	ctx context.Context,
	bridge *server,
	cfg listenConfig,
	logger zerolog.Logger,
	onListening func(net.Addr),
) error {
	ln, err := net.Listen("tcp", net.JoinHostPort(cfg.bindHost, cfg.port))
	if err != nil {
		return err
	}
	defer func() {
		_ = ln.Close()
	}()

	httpServer := &http.Server{
		Handler:           bridge.handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       3 * time.Minute,
		WriteTimeout:      3 * time.Minute,
		IdleTimeout:       2 * time.Minute,
	}

	port := cfg.port
	if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok {
		port = strconv.Itoa(tcpAddr.Port)
	}
	logger.Info().
		Str("event", "listening").
		Str("addr", ln.Addr().String()).
		Str("port", port).
		Msg("Google Messages bridge listening")
	if onListening != nil {
		onListening(ln.Addr())
	}

	serveErr := make(chan error, 1)
	go func() {
		err := httpServer.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			serveErr <- nil
			return
		}
		serveErr <- err
	}()

	select {
	case err := <-serveErr:
		bridge.Close()
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGraceTimeout)
		defer cancel()
		if shutdownErr := httpServer.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Warn().Err(shutdownErr).Msg("HTTP server shutdown grace period elapsed; forcing close")
			_ = httpServer.Close()
		}
		bridge.Close()
		if err := <-serveErr; err != nil {
			return err
		}
		return nil
	}
}

func defaultGetenv(key string) string {
	return os.Getenv(key)
}
