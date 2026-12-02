package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

type trackedPairing struct {
	fakePairing
	closed atomic.Int32
}

func (p *trackedPairing) Wait(ctx context.Context) (string, string, error) {
	<-ctx.Done()
	return "", "", ctx.Err()
}

func (p *trackedPairing) Close() {
	p.closed.Add(1)
}

type trackedSession struct {
	fakeSession
	closed atomic.Int32
}

func (s *trackedSession) Close() {
	s.closed.Add(1)
}

func TestLoadListenConfig(t *testing.T) {
	env := map[string]string{
		"BIND_HOST":               "127.0.0.1",
		"PORT":                    "0",
		"BRIDGE_EXIT_ON_STDIN_EOF": "1",
		"BRIDGE_PARENT_PID":       "4242",
	}
	cfg, err := loadListenConfig(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("loadListenConfig returned unexpected error: %v", err)
	}
	if cfg.bindHost != "127.0.0.1" || cfg.port != "0" || !cfg.exitOnStdinEOF || cfg.parentPID != 4242 {
		t.Fatalf("unexpected config: %+v", cfg)
	}

	defaults, err := loadListenConfig(func(string) string { return "" })
	if err != nil {
		t.Fatalf("default loadListenConfig failed: %v", err)
	}
	if defaults.port != "8080" || defaults.exitOnStdinEOF || defaults.parentPID != 0 {
		t.Fatalf("unexpected defaults: %+v", defaults)
	}

	for _, bad := range []map[string]string{
		{"PORT": "-1"},
		{"PORT": "70000"},
		{"PORT": "not-a-port"},
		{"BRIDGE_EXIT_ON_STDIN_EOF": "maybe"},
		{"BRIDGE_PARENT_PID": "1"},
		{"BRIDGE_PARENT_PID": "abc"},
	} {
		if _, err := loadListenConfig(func(k string) string { return bad[k] }); err == nil {
			t.Fatalf("expected error for invalid env %+v", bad)
		}
	}
}

func TestRunServerEphemeralPortAndGracefulShutdown(t *testing.T) {
	pair := &trackedPairing{}
	sess := &trackedSession{}
	bridge, err := newServer(testToken, &fakeProtocol{pair: pair, session: sess}, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan net.Addr, 1)
	done := make(chan error, 1)
	go func() {
		done <- runServer(ctx, bridge, listenConfig{bindHost: "127.0.0.1", port: "0"}, zerolog.Nop(), func(addr net.Addr) {
			addrCh <- addr
		})
	}()

	var addr net.Addr
	select {
	case addr = <-addrCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server to listen")
	}

	tcpAddr, ok := addr.(*net.TCPAddr)
	if !ok || !tcpAddr.IP.IsLoopback() || tcpAddr.Port <= 0 {
		t.Fatalf("expected loopback ephemeral port, got %v", addr)
	}

	baseURL := "http://" + addr.String()
	resp, err := http.Get(baseURL + "/health")
	if err != nil {
		t.Fatalf("health check failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d, want 200", resp.StatusCode)
	}

	// Open both an active pairing flow and an active cached session so Close()
	// must tear down both on graceful shutdown.
	postJSON := func(path string, payload any) {
		t.Helper()
		raw, _ := json.Marshal(payload)
		req, _ := http.NewRequest(http.MethodPost, baseURL+path, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+testToken)
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s failed: %v", path, err)
		}
		_ = r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("POST %s status = %d, want 200", path, r.StatusCode)
		}
	}
	postJSON("/v1/connect", map[string]any{"credentials": map[string]string{"start": "1"}})
	postJSON("/v1/sync", map[string]any{"credentials": map[string]string{"session": "paired-session"}, "limit": 5})

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runServer returned error on shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server shutdown")
	}

	if pair.closed.Load() < 1 {
		t.Fatalf("expected active pairing flow to be closed on shutdown, got %d", pair.closed.Load())
	}
	if sess.closed.Load() < 1 {
		t.Fatalf("expected active session to be closed on shutdown, got %d", sess.closed.Load())
	}
}

func TestWatchStdinEOFCancelsServer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pr, pw := io.Pipe()
	watchStdinEOF(ctx, pr, cancel)

	select {
	case <-ctx.Done():
		t.Fatal("context cancelled before stdin closed")
	case <-time.After(25 * time.Millisecond):
	}

	_ = pw.Close()
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected context to cancel after stdin EOF")
	}
}

func TestWatchParentPIDCancelsWhenParentExits(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var parentUp atomic.Bool
	parentUp.Store(true)
	watchParentPID(ctx, 99999, 10*time.Millisecond, func(int) bool {
		return parentUp.Load()
	}, cancel)

	select {
	case <-ctx.Done():
		t.Fatal("context cancelled while parent was still alive")
	case <-time.After(35 * time.Millisecond):
	}

	parentUp.Store(false)
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected context to cancel once parent exited")
	}
}

type blockingSyncSession struct {
	fakeSession
	started chan struct{}
	release chan struct{}
	closed  atomic.Int32
}

func (s *blockingSyncSession) Sync(ctx context.Context, _ syncCursor, _ *time.Time, _ int, _ string) ([]rawMessage, []conversationThread, syncCursor, error) {
	close(s.started)
	select {
	case <-s.release:
	case <-ctx.Done():
	}
	return nil, nil, syncCursor{}, nil
}

func (s *blockingSyncSession) Close() {
	s.closed.Add(1)
}

func TestRunServerForcedShutdownExitsCleanlyAfterGraceTimeout(t *testing.T) {
	prevGrace := shutdownGraceTimeout
	shutdownGraceTimeout = 50 * time.Millisecond
	t.Cleanup(func() { shutdownGraceTimeout = prevGrace })

	sess := &blockingSyncSession{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	defer close(sess.release)

	bridge, err := newServer(testToken, &fakeProtocol{pair: &trackedPairing{}, session: sess}, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan net.Addr, 1)
	done := make(chan error, 1)
	go func() {
		done <- runServer(ctx, bridge, listenConfig{bindHost: "127.0.0.1", port: "0"}, zerolog.Nop(), func(addr net.Addr) {
			addrCh <- addr
		})
	}()

	var addr net.Addr
	select {
	case addr = <-addrCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server to listen")
	}

	// Start a /v1/sync request that blocks past shutdownGraceTimeout.
	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		raw, _ := json.Marshal(map[string]any{
			"credentials": map[string]string{"session": "paired-session"},
			"limit":       5,
		})
		req, _ := http.NewRequest(http.MethodPost, "http://"+addr.String()+"/v1/sync", bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+testToken)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()

	select {
	case <-sess.started:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for /v1/sync handler to start")
	}

	// Trigger shutdown while /v1/sync is still blocked past the 50ms grace period.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected clean nil exit after forced shutdown timeout, got: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for forced shutdown")
	}

	if sess.closed.Load() < 1 {
		t.Fatalf("expected active session to be closed on forced shutdown, got %d", sess.closed.Load())
	}
	<-reqDone
}

type gatedProtocol struct {
	pairStarted    chan struct{}
	pairRelease    chan struct{}
	pair           *trackedPairing
	sessionStarted chan struct{}
	sessionRelease chan struct{}
	session        *trackedSession
}

func (p *gatedProtocol) StartPairing(_ context.Context, _ pairingMethod, _ map[string]string) (pairing, error) {
	close(p.pairStarted)
	<-p.pairRelease
	return p.pair, nil
}

func (p *gatedProtocol) OpenSession(_ context.Context, _ string) (bridgeSession, error) {
	close(p.sessionStarted)
	<-p.sessionRelease
	return p.session, nil
}

func TestClosePreventsLatePairingAndSessionInsertion(t *testing.T) {
	proto := &gatedProtocol{
		pairStarted:    make(chan struct{}),
		pairRelease:    make(chan struct{}),
		pair:           &trackedPairing{},
		sessionStarted: make(chan struct{}),
		sessionRelease: make(chan struct{}),
		session:        &trackedSession{},
	}
	bridge, err := newServer(testToken, proto, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}

	connectDone := make(chan struct{})
	go func() {
		defer close(connectDone)
		req, _ := http.NewRequest(http.MethodPost, "/v1/connect", bytes.NewBufferString(`{"credentials":{"start":"1"}}`))
		req.Header.Set("Authorization", "Bearer "+testToken)
		bridge.handler().ServeHTTP(newDummyResponseWriter(), req)
	}()

	sessionDone := make(chan error, 1)
	go func() {
		_, openErr := bridge.getSession(context.Background(), "paired-session")
		sessionDone <- openErr
	}()

	<-proto.pairStarted
	<-proto.sessionStarted

	// Sweep and mark server closed BEFORE StartPairing and OpenSession return.
	bridge.Close()

	close(proto.pairRelease)
	close(proto.sessionRelease)

	<-connectDone
	if openErr := <-sessionDone; openErr == nil {
		t.Fatal("expected getSession to reject after server.Close()")
	}

	if proto.pair.closed.Load() != 1 {
		t.Fatalf("expected late pairing to be closed once, got %d", proto.pair.closed.Load())
	}
	if proto.session.closed.Load() != 1 {
		t.Fatalf("expected late session to be closed once, got %d", proto.session.closed.Load())
	}

	bridge.flowsMu.Lock()
	flowCount := len(bridge.flows)
	bridge.flowsMu.Unlock()
	if flowCount != 0 {
		t.Fatalf("expected no retained flows after Close(), got %d", flowCount)
	}

	bridge.sessionsMu.Lock()
	sessionCount := len(bridge.sessions)
	bridge.sessionsMu.Unlock()
	if sessionCount != 0 {
		t.Fatalf("expected no retained sessions after Close(), got %d", sessionCount)
	}
}

type dummyResponseWriter struct {
	header http.Header
	code   int
}

func newDummyResponseWriter() *dummyResponseWriter {
	return &dummyResponseWriter{header: make(http.Header)}
}

func (d *dummyResponseWriter) Header() http.Header         { return d.header }
func (d *dummyResponseWriter) Write(p []byte) (int, error) { return len(p), nil }
func (d *dummyResponseWriter) WriteHeader(code int)        { d.code = code }
