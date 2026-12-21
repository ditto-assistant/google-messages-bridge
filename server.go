package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-gmessages/pkg/libgm"
)

const (
	maxRequestBody         = 1 << 20
	maxSendRequestBody     = 36 << 20
	pairingTTL             = 5 * time.Minute
	sessionIdleTTL         = 30 * time.Minute
	maxSyncLimit           = 500
	defaultSyncLimit       = 500
	defaultThreadPageLimit = 50
	minimumBridgeToken     = 32
)

type pairResult struct {
	session     string
	displayName string
	err         error
}

type pairFlow struct {
	pairing pairing
	result  chan pairResult
	expires time.Time
}

type managedSession struct {
	session bridgeSession
	lastUse time.Time
}

type openSessionCall struct {
	done    chan struct{}
	session bridgeSession
	err     error
}

type sessionLiveness interface {
	Alive() bool
}

func sessionAlive(session bridgeSession) bool {
	if session == nil {
		return false
	}
	if check, ok := session.(sessionLiveness); ok {
		return check.Alive()
	}
	return true
}

type server struct {
	token    string
	protocol protocol
	logger   zerolog.Logger
	now      func() time.Time

	stopOnce sync.Once
	stopCh   chan struct{}

	flowsMu     sync.Mutex
	flows       map[string]*pairFlow
	flowsClosed bool

	sessionsMu     sync.Mutex
	sessions       map[[sha256.Size]byte]*managedSession
	opening        map[[sha256.Size]byte]*openSessionCall
	sessionsClosed bool
}

func newServer(token string, proto protocol, logger zerolog.Logger) (*server, error) {
	if len(token) < minimumBridgeToken {
		return nil, fmt.Errorf("BRIDGE_TOKEN must be at least %d characters", minimumBridgeToken)
	}
	if proto == nil {
		return nil, errors.New("protocol is required")
	}
	s := &server{
		token: token, protocol: proto, logger: logger, now: time.Now,
		stopCh:   make(chan struct{}),
		flows:    make(map[string]*pairFlow),
		sessions: make(map[[sha256.Size]byte]*managedSession),
		opening:  make(map[[sha256.Size]byte]*openSessionCall),
	}
	go s.cleanupLoop()
	return s, nil
}

func (s *server) handler() http.Handler {
	mux := http.NewServeMux()
	health := func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
	mux.HandleFunc("GET /health", health)
	mux.HandleFunc("GET /healthz", health)
	mux.Handle("POST /v1/connect", s.authenticate(http.HandlerFunc(s.handleConnect)))
	mux.Handle("POST /v1/sync", s.authenticate(http.HandlerFunc(s.handleSync)))
	mux.Handle("POST /v1/thread-messages", s.authenticate(http.HandlerFunc(s.handleThreadMessages)))
	mux.Handle("POST /v1/send", s.authenticate(http.HandlerFunc(s.handleSend)))
	mux.Handle("POST /v1/media/download", s.authenticate(http.HandlerFunc(s.handleMediaDownload)))
	return mux
}

func (s *server) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "Bearer "
		header := r.Header.Get("Authorization")
		if !strings.HasPrefix(header, prefix) || subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(header, prefix)), []byte(s.token)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *server) handleConnect(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Credentials credentials `json:"credentials"`
	}
	if err := decodeRequest(r, &request); err != nil {
		writeClientError(w, http.StatusBadRequest, err)
		return
	}
	if flowID := stringCredential(request.Credentials, "flowID"); flowID != "" {
		s.pollPairing(w, flowID)
		return
	}
	method := pairingMethodQR
	cookies := map[string]string(nil)
	cookieJSON := stringCredential(request.Credentials, "cookies")
	if cookieJSON != "" {
		method = pairingMethodGoogle
		var err error
		cookies, err = parseCookies(cookieJSON)
		if err != nil {
			writeClientError(w, http.StatusBadRequest, err)
			return
		}
	}
	if requested := stringCredential(request.Credentials, "method"); requested != "" {
		method = pairingMethod(requested)
	}
	if method != pairingMethodQR && method != pairingMethodGoogle {
		writeClientError(w, http.StatusBadRequest, errors.New("method must be qr or google"))
		return
	}
	if method == pairingMethodGoogle && len(cookies) == 0 {
		writeClientError(w, http.StatusBadRequest, errors.New("Google-account pairing requires cookies"))
		return
	}
	pairCtx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
	defer cancel()
	pair, err := s.protocol.StartPairing(pairCtx, method, cookies)
	if err != nil {
		if denial := pairingDenial(err); method == pairingMethodGoogle && denial != "" {
			// Never log provider text, response bodies or the signed request.
			s.logger.Warn().Str("error", denial).Msg("failed to start Google Messages pairing")
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": denial})
			return
		}
		s.logger.Warn().Str("error", startPairingErrorMessage(err)).Msg("failed to start Google Messages pairing")
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": startPairingErrorMessage(err)})
		return
	}
	flowID := uuid.NewString()
	flow := &pairFlow{pairing: pair, result: make(chan pairResult, 1), expires: s.now().Add(pairingTTL)}
	s.flowsMu.Lock()
	if s.flowsClosed {
		s.flowsMu.Unlock()
		pair.Close()
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "bridge is shutting down"})
		return
	}
	s.flows[flowID] = flow
	s.flowsMu.Unlock()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), pairingTTL)
		defer cancel()
		session, displayName, waitErr := pair.Wait(ctx)
		flow.result <- pairResult{session: session, displayName: displayName, err: waitErr}
		close(flow.result)
	}()
	s.writePairingChallenge(w, flowID, pair.Challenge())
}

func (s *server) pollPairing(w http.ResponseWriter, flowID string) {
	s.flowsMu.Lock()
	flow := s.flows[flowID]
	s.flowsMu.Unlock()
	if flow == nil || s.now().After(flow.expires) {
		writeJSON(w, http.StatusGone, map[string]string{"error": "pairing expired; start again"})
		return
	}
	select {
	case result := <-flow.result:
		s.flowsMu.Lock()
		delete(s.flows, flowID)
		s.flowsMu.Unlock()
		flow.pairing.Close()
		if result.err != nil || result.session == "" {
			s.logger.Warn().Str("error", completePairingErrorMessage(result.err)).Msg("Google Messages pairing did not complete")
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": completePairingErrorMessage(result.err)})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"credentials": map[string]string{"session": result.session},
			"displayName": result.displayName,
		})
	default:
		s.writePairingChallenge(w, flowID, flow.pairing.Challenge())
	}
}

func (s *server) writePairingChallenge(w http.ResponseWriter, flowID string, challenge pairingChallenge) {
	writeJSON(w, http.StatusOK, map[string]any{"challenge": map[string]any{
		"field": "poll", "kind": challenge.Kind, "prompt": challenge.Prompt,
		"state": map[string]string{"flowID": flowID},
	}})
}

func (s *server) handleSync(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Credentials credentials `json:"credentials"`
		Cursor      string      `json:"cursor"`
		Since       string      `json:"since"`
		Limit       int         `json:"limit"`
		Mode        string      `json:"mode"`
	}
	if err := decodeRequest(r, &request); err != nil {
		writeClientError(w, http.StatusBadRequest, err)
		return
	}
	sessionValue := stringCredential(request.Credentials, "session")
	if sessionValue == "" {
		writeClientError(w, http.StatusBadRequest, errors.New("session is required"))
		return
	}
	mode := strings.TrimSpace(request.Mode)
	if mode != syncModeDefault && mode != syncModeCatalog && mode != syncModeLive {
		writeClientError(w, http.StatusBadRequest, errors.New("mode must be empty, catalog, or live"))
		return
	}
	cursor, err := decodeCursor(request.Cursor)
	if err != nil {
		writeClientError(w, http.StatusBadRequest, err)
		return
	}
	var since *time.Time
	if request.Since != "" {
		parsed, parseErr := time.Parse(time.RFC3339Nano, request.Since)
		if parseErr != nil {
			writeClientError(w, http.StatusBadRequest, errors.New("since must be RFC 3339"))
			return
		}
		since = &parsed
	}
	limit := request.Limit
	if limit == 0 {
		limit = defaultSyncLimit
	}
	if limit < 1 || limit > maxSyncLimit {
		writeClientError(w, http.StatusBadRequest, fmt.Errorf("limit must be between 1 and %d", maxSyncLimit))
		return
	}
	bridge, err := s.getSession(r.Context(), sessionValue)
	if err != nil {
		s.logger.Warn().Err(err).Msg("failed to open Google Messages session")
		writeUpstreamError(w, err, "session could not connect; reconnect Google Messages")
		return
	}
	messages, threads, next, err := bridge.Sync(r.Context(), cursor, since, limit, mode)
	if err != nil {
		s.logger.Warn().Err(err).Msg("Google Messages sync failed")
		writeUpstreamError(w, err, "sync failed; ensure the Android phone is online")
		return
	}
	nextValue, err := encodeCursor(next)
	if err != nil {
		s.logger.Error().Err(err).Msg("failed to encode Google Messages cursor")
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not save sync position"})
		return
	}
	response := map[string]any{"messages": messages, "threads": threads, "nextCursor": nextValue}
	addRefreshedSession(response, bridge)
	writeJSON(w, http.StatusOK, response)
}

func (s *server) handleThreadMessages(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Credentials credentials `json:"credentials"`
		ThreadID    string      `json:"threadId"`
		Cursor      string      `json:"cursor"`
		Limit       int         `json:"limit"`
	}
	if err := decodeRequest(r, &request); err != nil {
		writeClientError(w, http.StatusBadRequest, err)
		return
	}
	sessionValue := stringCredential(request.Credentials, "session")
	request.ThreadID = strings.TrimSpace(request.ThreadID)
	if sessionValue == "" || request.ThreadID == "" {
		writeClientError(w, http.StatusBadRequest, errors.New("session and threadId are required"))
		return
	}
	limit := request.Limit
	if limit == 0 {
		limit = defaultThreadPageLimit
	}
	if limit < 1 || limit > maxThreadMessagesLimit {
		writeClientError(w, http.StatusBadRequest, fmt.Errorf("limit must be between 1 and %d", maxThreadMessagesLimit))
		return
	}
	if request.Cursor != "" {
		if _, err := decodeMessageCursor(request.Cursor); err != nil {
			writeClientError(w, http.StatusBadRequest, err)
			return
		}
	}
	bridge, err := s.getSession(r.Context(), sessionValue)
	if err != nil {
		s.logger.Warn().Err(err).Msg("failed to open Google Messages session")
		writeUpstreamError(w, err, "session could not connect; reconnect Google Messages")
		return
	}
	messages, thread, nextCursor, hasMore, err := bridge.FetchThreadMessages(r.Context(), request.ThreadID, request.Cursor, limit)
	if err != nil {
		s.logger.Warn().Err(err).Str("thread_id", request.ThreadID).Msg("Google Messages thread fetch failed")
		writeUpstreamError(w, err, "failed to load messages; ensure the Android phone is online")
		return
	}
	response := map[string]any{
		"messages":   messages,
		"nextCursor": nextCursor,
		"hasMore":    hasMore,
	}
	if thread != nil {
		response["thread"] = thread
	}
	addRefreshedSession(response, bridge)
	writeJSON(w, http.StatusOK, response)
}

func (s *server) handleSend(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Credentials credentials      `json:"credentials"`
		ThreadID    string           `json:"threadId"`
		Text        string           `json:"text"`
		Attachments []sendAttachment `json:"attachments"`
	}
	if err := decodeRequestWithLimit(r, &request, maxSendRequestBody); err != nil {
		writeClientError(w, http.StatusBadRequest, err)
		return
	}
	sessionValue := stringCredential(request.Credentials, "session")
	request.ThreadID = strings.TrimSpace(request.ThreadID)
	request.Text = strings.TrimSpace(request.Text)
	if sessionValue == "" || request.ThreadID == "" || (request.Text == "" && len(request.Attachments) == 0) {
		writeClientError(w, http.StatusBadRequest, errors.New("session, threadId, and text or attachments are required"))
		return
	}
	if len(request.Text) > 16<<10 {
		writeClientError(w, http.StatusBadRequest, errors.New("text is too large"))
		return
	}
	if len(request.Attachments) > maxSendAttachments {
		writeClientError(w, http.StatusBadRequest, fmt.Errorf("at most %d attachments are allowed", maxSendAttachments))
		return
	}
	var totalAttachmentBytes int
	for i := range request.Attachments {
		raw, decErr := base64.StdEncoding.DecodeString(strings.TrimSpace(request.Attachments[i].Data))
		if decErr != nil || len(raw) == 0 {
			writeClientError(w, http.StatusBadRequest, errors.New("attachment data must be non-empty base64"))
			return
		}
		if len(raw) > maxSendAttachmentBytes {
			writeClientError(w, http.StatusBadRequest, errors.New("attachment exceeds maximum 10 MiB upload limit"))
			return
		}
		totalAttachmentBytes += len(raw)
		if totalAttachmentBytes > maxSendTotalBytes {
			writeClientError(w, http.StatusBadRequest, errors.New("attachments exceed maximum 25 MiB total upload limit"))
			return
		}
		request.Attachments[i].rawBytes = raw
	}
	bridge, err := s.getSession(r.Context(), sessionValue)
	if err != nil {
		writeUpstreamError(w, err, "session could not connect; reconnect Google Messages")
		return
	}
	message, err := bridge.Send(r.Context(), request.ThreadID, request.Text, request.Attachments)
	if err != nil {
		s.logger.Warn().Err(err).Str("thread_id", request.ThreadID).Msg("Google Messages send failed")
		writeUpstreamError(w, err, "send failed; ensure the Android phone is online and Google Messages is the default SMS app")
		return
	}
	response := map[string]any{"message": message}
	addRefreshedSession(response, bridge)
	writeJSON(w, http.StatusOK, response)
}

func (s *server) handleMediaDownload(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Credentials   credentials `json:"credentials"`
		MediaID       string      `json:"mediaId"`
		DecryptionKey string      `json:"decryptionKey"`
		ContentType   string      `json:"contentType"`
	}
	if err := decodeRequest(r, &request); err != nil {
		writeClientError(w, http.StatusBadRequest, err)
		return
	}
	sessionValue := stringCredential(request.Credentials, "session")
	mediaID := strings.TrimSpace(request.MediaID)
	keyRaw := strings.TrimSpace(request.DecryptionKey)
	if sessionValue == "" || mediaID == "" || keyRaw == "" {
		writeClientError(w, http.StatusBadRequest, errors.New("session, mediaId, and decryptionKey are required"))
		return
	}
	if len(mediaID) > 512 || len(keyRaw) > 512 {
		writeClientError(w, http.StatusBadRequest, errors.New("mediaId or decryptionKey is too large"))
		return
	}
	keyBytes, err := base64.StdEncoding.DecodeString(keyRaw)
	if err != nil || len(keyBytes) == 0 || len(keyBytes) > 128 {
		writeClientError(w, http.StatusBadRequest, errors.New("decryptionKey must be valid base64"))
		return
	}
	bridge, err := s.getSession(r.Context(), sessionValue)
	if err != nil {
		s.logger.Warn().Err(err).Msg("failed to open Google Messages session for media download")
		writeUpstreamError(w, err, "session could not connect; reconnect Google Messages")
		return
	}
	data, err := bridge.DownloadMedia(r.Context(), mediaID, keyBytes)
	if err != nil {
		s.logger.Warn().Err(err).Str("media_id", mediaID).Msg("Google Messages media download failed")
		writeUpstreamError(w, err, "could not download attachment; ensure the Android phone is online")
		return
	}
	contentType := sanitizeMediaContentType(request.ContentType)
	if contentType == "" {
		contentType = http.DetectContentType(data)
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "private, no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func sanitizeMediaContentType(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if idx := strings.IndexByte(trimmed, ';'); idx >= 0 {
		trimmed = strings.TrimSpace(trimmed[:idx])
	}
	if trimmed == "" || len(trimmed) > 128 || strings.ContainsAny(trimmed, "\r\n ") {
		return ""
	}
	major, minor, ok := strings.Cut(trimmed, "/")
	if !ok || major == "" || minor == "" || minor == "*" {
		return ""
	}
	return strings.ToLower(major + "/" + minor)
}

func writeUpstreamError(w http.ResponseWriter, err error, fallbackMessage string) {
	var rl *rateLimitError
	if errors.As(err, &rl) {
		secs := int(rl.RetryAfter.Seconds())
		if secs < 1 {
			secs = int(defaultRateLimitRetry.Seconds())
		}
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error":             "Google Messages is temporarily rate-limiting requests; retrying shortly",
			"retryAfterSeconds": secs,
		})
		return
	}
	writeJSON(w, http.StatusBadGateway, map[string]string{"error": fallbackMessage})
}

func refreshedSessionValue(session bridgeSession) (string, bool) {
	refresher, ok := session.(sessionRefresher)
	if !ok {
		return "", false
	}
	return refresher.RefreshedSession()
}

// addRefreshedSession attaches the caller-persistable session blob to a
// success response when the live session observed Google rotating its
// cookies. Sessions that stream raw bytes (media download) have no JSON
// envelope to carry it, so rotation detection there relies on the next JSON
// endpoint call instead.
func addRefreshedSession(response map[string]any, session bridgeSession) {
	if refreshed, changed := refreshedSessionValue(session); changed {
		response["refreshedSession"] = refreshed
	}
}

func (s *server) getSession(ctx context.Context, opaque string) (bridgeSession, error) {
	key := sha256.Sum256([]byte(opaque))
	for {
		var deadSession bridgeSession
		s.sessionsMu.Lock()
		if s.sessionsClosed {
			s.sessionsMu.Unlock()
			return nil, errors.New("bridge is shutting down")
		}
		if existing := s.sessions[key]; existing != nil {
			if sessionAlive(existing.session) {
				existing.lastUse = s.now()
				session := existing.session
				s.sessionsMu.Unlock()
				return session, nil
			}
			deadSession = existing.session
			delete(s.sessions, key)
		}
		if inflight := s.opening[key]; inflight != nil {
			s.sessionsMu.Unlock()
			if deadSession != nil {
				deadSession.Close()
			}
			select {
			case <-inflight.done:
				if inflight.err != nil {
					return nil, inflight.err
				}
				if sessionAlive(inflight.session) {
					return inflight.session, nil
				}
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-s.stopCh:
				return nil, errors.New("bridge is shutting down")
			}
		}
		call := &openSessionCall{done: make(chan struct{})}
		if s.opening == nil {
			s.opening = make(map[[sha256.Size]byte]*openSessionCall)
		}
		s.opening[key] = call
		s.sessionsMu.Unlock()

		if deadSession != nil {
			deadSession.Close()
		}

		// Detach the OpenSession handshake from a single caller's cancellation
		// when multiple callers share the same in-flight open, bounded by a 45s cap
		// and canceled promptly on server shutdown.
		openCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 45*time.Second)
		stopWatchDone := make(chan struct{})
		go func() {
			defer close(stopWatchDone)
			select {
			case <-s.stopCh:
				cancel()
			case <-openCtx.Done():
			}
		}()
		var opened bridgeSession
		var err error
		func() {
			defer func() {
				if recover() != nil {
					err = errors.New("session opener panicked")
				}
			}()
			opened, err = s.protocol.OpenSession(openCtx, opaque)
		}()
		cancel()
		<-stopWatchDone

		s.sessionsMu.Lock()
		delete(s.opening, key)
		if err != nil {
			call.err = err
			close(call.done)
			s.sessionsMu.Unlock()
			return nil, err
		}
		if s.sessionsClosed {
			call.err = errors.New("bridge is shutting down")
			close(call.done)
			s.sessionsMu.Unlock()
			opened.Close()
			return nil, call.err
		}
		if existing := s.sessions[key]; existing != nil && sessionAlive(existing.session) {
			existing.lastUse = s.now()
			call.session = existing.session
			close(call.done)
			s.sessionsMu.Unlock()
			opened.Close()
			return existing.session, nil
		}
		s.sessions[key] = &managedSession{session: opened, lastUse: s.now()}
		call.session = opened
		close(call.done)
		s.sessionsMu.Unlock()
		return opened, nil
	}
}

func (s *server) cleanupLoop() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
		}
		now := s.now()
		s.flowsMu.Lock()
		for id, flow := range s.flows {
			if now.After(flow.expires) {
				flow.pairing.Close()
				delete(s.flows, id)
			}
		}
		s.flowsMu.Unlock()

		var stale []bridgeSession
		s.sessionsMu.Lock()
		for key, managed := range s.sessions {
			if now.Sub(managed.lastUse) > sessionIdleTTL || !sessionAlive(managed.session) {
				stale = append(stale, managed.session)
				delete(s.sessions, key)
			}
		}
		s.sessionsMu.Unlock()
		for _, sess := range stale {
			sess.Close()
		}
	}
}

func decodeRequest(r *http.Request, target any) error {
	return decodeRequestWithLimit(r, target, maxRequestBody)
}

func decodeRequestWithLimit(r *http.Request, target any, limit int64) error {
	reader := http.MaxBytesReader(nil, r.Body, limit)
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return errors.New("request body must be valid JSON")
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("request body must contain one JSON object")
	}
	return nil
}

func parseCookies(value string) (map[string]string, error) {
	if strings.TrimSpace(value) == "" || len(value) > maxRequestBody {
		return nil, errors.New("cookies must be a non-empty JSON object")
	}
	var cookies map[string]string
	if err := json.Unmarshal([]byte(value), &cookies); err != nil || len(cookies) == 0 {
		return nil, errors.New("cookies must be a JSON object with string values")
	}
	for name, cookie := range cookies {
		if strings.TrimSpace(name) == "" || cookie == "" || len(name) > 256 || len(cookie) > 16<<10 {
			return nil, errors.New("cookies contain an invalid entry")
		}
	}
	return cookies, nil
}

func stringCredential(values credentials, key string) string {
	value, _ := values[key].(string)
	return strings.TrimSpace(value)
}

func startPairingErrorMessage(err error) string {
	switch {
	case errors.Is(err, libgm.ErrNoDevicesFound):
		return "no Android phone running Google Messages was found on this Google account"
	case errors.Is(err, libgm.ErrPhoneInactive):
		return "the Android phone has not been online recently; open Google Messages on your phone and try again"
	default:
		return "could not start pairing; check Google Messages on the Android phone and try again"
	}
}

func completePairingErrorMessage(err error) string {
	switch {
	case errors.Is(err, libgm.ErrIncorrectEmoji):
		return "the emoji selected on the Android phone did not match; start again"
	case errors.Is(err, libgm.ErrPairingCancelled):
		return "pairing was cancelled on the Android phone; start again"
	case errors.Is(err, libgm.ErrPairingTimeout):
		return "pairing timed out waiting for confirmation on the Android phone; start again"
	default:
		return "pairing was rejected or expired; start again"
	}
}

func writeClientError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
