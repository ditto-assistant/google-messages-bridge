package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	gmutil "go.mau.fi/mautrix-gmessages/pkg/libgm/util"
	"go.mau.fi/util/exhttp"
	"google.golang.org/protobuf/proto"
)

const pairedDeviceName = "Ditto"

func init() {
	// Identify the bridge as "Ditto" in Google Messages' Paired devices list
	// instead of libgm's default "libgm", while keeping DeviceType_TABLET so
	// pairing does not displace the user's browser session.
	gmutil.BrowserDetailsMessage.OS = pairedDeviceName
}

const (
	defaultHistoryWindow     = 30 * 24 * time.Hour
	liveOverlap              = 5 * time.Minute
	conversationPageSize     = 100
	messagePageSize          = 50
	maxThreadMessagesLimit   = 100
	maxProtocolCallsPerSync  = 20
	maxLiveProtocolCalls     = 8
	maxBatchFreshInboxChecks = 3
	maxLiveBufferedMessages  = 500
	maxLiveBufferedThreads   = 200
	maxConvCacheEntries      = 500
	maxOpaqueSessionBytes    = 1 << 20
	defaultRateLimitRetry    = 60 * time.Second
	minRateLimitRetry        = 15 * time.Second
	maxRateLimitRetry        = time.Hour
)

type rateLimitError struct {
	RetryAfter time.Duration
	Err        error
}

func (e *rateLimitError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("rate limited by Google Messages: %v", e.Err)
	}
	return "rate limited by Google Messages"
}

func (e *rateLimitError) Unwrap() error {
	return e.Err
}

func parseRetryAfter(raw string, now time.Time) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(raw, 64); err == nil && secs > 0 {
		return time.Duration(secs * float64(time.Second))
	}
	if when, err := http.ParseTime(raw); err == nil {
		if delta := when.Sub(now); delta > 0 {
			return delta
		}
	}
	return 0
}

func clampRateLimitRetry(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultRateLimitRetry
	}
	if d < minRateLimitRetry {
		return minRateLimitRetry
	}
	if d > maxRateLimitRetry {
		return maxRateLimitRetry
	}
	return d
}

func classifyRateLimit(err error) error {
	if err == nil {
		return nil
	}
	var existing *rateLimitError
	if errors.As(err, &existing) {
		return err
	}
	var httpErr events.HTTPError
	if errors.As(err, &httpErr) && httpErr.Resp != nil && httpErr.Resp.StatusCode == http.StatusTooManyRequests {
		retryAfter := clampRateLimitRetry(parseRetryAfter(httpErr.Resp.Header.Get("Retry-After"), time.Now().UTC()))
		return &rateLimitError{RetryAfter: retryAfter, Err: err}
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "resource_exhausted") {
		return &rateLimitError{RetryAfter: defaultRateLimitRetry, Err: err}
	}
	return err
}

type libGMProtocol struct {
	logger zerolog.Logger
}

func newLibGMProtocol(logger zerolog.Logger) *libGMProtocol {
	return &libGMProtocol{logger: logger}
}

type libGMPairing struct {
	client   *libgm.Client
	auth     *libgm.AuthData
	session  *libgm.PairingSession
	emoji    string
	bgCancel context.CancelFunc
	once     sync.Once
}

type libGMQRPairing struct {
	client      *libgm.Client
	auth        *libgm.AuthData
	pairSuccess chan *gmproto.PairedData
	bgCancel    context.CancelFunc
	qrMu        sync.RWMutex
	qr          string
	once        sync.Once
}

func (p *libGMProtocol) StartPairing(ctx context.Context, method pairingMethod, cookies map[string]string) (pairing, error) {
	switch method {
	case pairingMethodQR:
		return p.startQRPairing(ctx)
	case pairingMethodGoogle:
		return p.startGooglePairing(ctx, cookies)
	default:
		return nil, fmt.Errorf("unsupported pairing method %q", method)
	}
}

func (p *libGMProtocol) startGooglePairing(ctx context.Context, cookies map[string]string) (pairing, error) {
	jar := pairingCookies(cookies)
	if len(jar) == 0 {
		return nil, errors.New("Google-account pairing requires cookies")
	}
	token, err := parseBotGuardToken(cookies)
	if err != nil {
		return nil, err
	}
	auth := libgm.NewAuthData()
	auth.SetCookies(jar)
	client := libgm.NewClient(auth, nil, p.logger, exhttp.SensibleClientSettings)
	if err := client.FetchConfig(ctx); err != nil {
		client.Disconnect()
		return nil, fmt.Errorf("fetch Messages configuration: %w", err)
	}
	// Long-polling during emoji confirmation must outlive the initial /v1/connect
	// request context, which is cancelled as soon as the emoji challenge is returned.
	bgCtx, bgCancel := context.WithTimeout(context.Background(), pairingTTL)
	emoji, session, err := client.StartGaiaPairing(ctx, bgCtx, token)
	if err != nil {
		client.Disconnect()
		bgCancel()
		return nil, fmt.Errorf("start Google-account pairing: %w", err)
	}
	return &libGMPairing{client: client, auth: auth, session: session, emoji: emoji, bgCancel: bgCancel}, nil
}

func (p *libGMProtocol) startQRPairing(ctx context.Context) (pairing, error) {
	auth := libgm.NewAuthData()
	client := libgm.NewClient(auth, nil, p.logger, exhttp.SensibleClientSettings)
	pairSuccess := make(chan *gmproto.PairedData, 1)
	callback := func(data *gmproto.PairedData) {
		select {
		case pairSuccess <- data:
		default:
		}
	}
	client.PairCallback.Store(&callback)
	if err := client.FetchConfig(ctx); err != nil {
		client.Disconnect()
		return nil, fmt.Errorf("fetch Messages configuration: %w", err)
	}
	bgCtx, bgCancel := context.WithTimeout(context.Background(), pairingTTL)
	qr, err := client.StartLogin(bgCtx)
	if err != nil {
		client.Disconnect()
		bgCancel()
		return nil, fmt.Errorf("start QR pairing: %w", err)
	}
	return &libGMQRPairing{
		client: client, auth: auth, pairSuccess: pairSuccess, bgCancel: bgCancel, qr: qr,
	}, nil
}

func (p *libGMPairing) Challenge() pairingChallenge {
	return pairingChallenge{Kind: "emoji", Prompt: p.emoji}
}

func (p *libGMQRPairing) Challenge() pairingChallenge {
	p.qrMu.RLock()
	defer p.qrMu.RUnlock()
	return pairingChallenge{Kind: "qr", Prompt: p.qr}
}

func (p *libGMPairing) Wait(ctx context.Context) (string, string, error) {
	phoneID, err := p.client.FinishGaiaPairing(ctx, p.session)
	if err != nil {
		return "", "", err
	}
	displayName := strings.TrimSpace(phoneID)
	if sourceID := strings.TrimSpace(p.auth.Mobile.GetSourceID()); sourceID != "" {
		displayName = sourceID
	}
	return serializeAuthData(p.auth, displayName)
}

const (
	qrRefreshInterval   = 30 * time.Second
	qrMaxAttempts       = 6
	qrPairingSettleTime = 2 * time.Second
)

func (p *libGMQRPairing) Wait(ctx context.Context) (string, string, error) {
	refresh := time.NewTimer(qrRefreshInterval)
	defer refresh.Stop()
	attemptsRemaining := qrMaxAttempts
	for {
		select {
		case data := <-p.pairSuccess:
			// Google Messages needs a moment to persist the linked device before
			// the bridge disconnects and opens the new session.
			settle := time.NewTimer(qrPairingSettleTime)
			select {
			case <-settle.C:
			case <-ctx.Done():
				settle.Stop()
				return "", "", ctx.Err()
			}
			displayName := strings.TrimSpace(data.GetMobile().GetSourceID())
			return serializeAuthData(p.auth, displayName)
		case <-refresh.C:
			attemptsRemaining--
			if attemptsRemaining <= 0 {
				return "", "", errors.New("QR pairing expired")
			}
			qr, err := p.client.RefreshPhoneRelay()
			if err != nil {
				return "", "", fmt.Errorf("refresh QR pairing: %w", err)
			}
			p.qrMu.Lock()
			p.qr = qr
			p.qrMu.Unlock()
			refresh.Reset(qrRefreshInterval)
		case <-ctx.Done():
			return "", "", ctx.Err()
		}
	}
}

func serializeAuthData(auth *libgm.AuthData, displayName string) (string, string, error) {
	raw, err := json.Marshal(auth)
	if err != nil {
		return "", "", fmt.Errorf("serialize paired session: %w", err)
	}
	displayName = strings.TrimSpace(displayName)
	if displayName == "" && auth.Mobile != nil {
		displayName = strings.TrimSpace(auth.Mobile.GetSourceID())
	}
	if displayName == "" {
		displayName = "Android phone"
	}
	return base64.RawURLEncoding.EncodeToString(raw), displayName, nil
}

func (p *libGMPairing) Close() {
	p.once.Do(func() {
		p.client.Disconnect()
		if p.bgCancel != nil {
			p.bgCancel()
		}
	})
}

func (p *libGMQRPairing) Close() {
	p.once.Do(func() {
		p.client.Disconnect()
		if p.bgCancel != nil {
			p.bgCancel()
		}
	})
}

type gmSyncClient interface {
	ListConversations(context.Context, *gmproto.ListConversationsRequest) (*gmproto.ListConversationsResponse, error)
	GetConversation(context.Context, string) (*gmproto.Conversation, error)
	FetchMessages(context.Context, string, int64, *gmproto.Cursor) (*gmproto.ListMessagesResponse, error)
	SendMessage(context.Context, *gmproto.SendMessageRequest) (*gmproto.SendMessageResponse, error)
	DownloadMedia(context.Context, string, []byte) (io.ReadCloser, error)
	UploadMedia(context.Context, []byte, string, string) (*gmproto.MediaContent, error)
	Disconnect()
}

type cachedConversation struct {
	conv     *gmproto.Conversation
	archived bool
	seq      uint64
}

type libGMSession struct {
	client gmSyncClient
	cancel context.CancelFunc
	logger zerolog.Logger
	mu     sync.Mutex
	syncMu sync.Mutex
	once   sync.Once
	dead   atomic.Bool

	activeThreadFetches atomic.Int32
	listedOnce          bool

	liveMu       sync.Mutex
	liveMessages map[string]rawMessage
	liveThreads  map[string]conversationThread
	convCache    map[string]cachedConversation
	convCacheSeq uint64
}

func (s *libGMSession) Alive() bool {
	return !s.dead.Load()
}

type gmSessionClient interface {
	SetEventHandler(libgm.EventHandler)
	Connect(context.Context) error
}

func connectAndWaitForSession(waitCtx, sessionCtx context.Context, client gmSessionClient, timeout time.Duration) error {
	return connectAndWaitForSessionWithEvents(waitCtx, sessionCtx, client, timeout, nil)
}

func connectAndWaitForSessionWithEvents(waitCtx, sessionCtx context.Context, client gmSessionClient, timeout time.Duration, onEvent func(any)) error {
	ready := make(chan struct{})
	fatal := make(chan error, 1)
	var readyOnce sync.Once
	client.SetEventHandler(func(event any) {
		switch value := event.(type) {
		case *events.ClientReady, *events.ListenRecovered:
			// libgm v0.2611.0 declares ClientReady but does not emit it. Its
			// first successful long poll emits ListenRecovered, including when
			// there was no preceding transport error.
			readyOnce.Do(func() { close(ready) })
		case *events.ListenFatalError:
			select {
			case fatal <- value.Error:
			default:
			}
		}
		if onEvent != nil {
			onEvent(event)
		}
	})
	if err := client.Connect(sessionCtx); err != nil {
		return fmt.Errorf("connect session: %w", err)
	}
	wait := time.NewTimer(timeout)
	defer wait.Stop()
	select {
	case <-ready:
		return nil
	case err := <-fatal:
		return fmt.Errorf("session listener failed: %w", err)
	case <-waitCtx.Done():
		return waitCtx.Err()
	case <-wait.C:
		return errors.New("timed out waiting for the Android phone")
	}
}

func (p *libGMProtocol) OpenSession(ctx context.Context, opaque string) (bridgeSession, error) {
	if len(opaque) > maxOpaqueSessionBytes*2 {
		return nil, errors.New("session is too large")
	}
	raw, err := base64.RawURLEncoding.DecodeString(opaque)
	if err != nil || len(raw) > maxOpaqueSessionBytes {
		return nil, errors.New("session is invalid")
	}
	auth := libgm.NewAuthData()
	if err := json.Unmarshal(raw, auth); err != nil {
		return nil, errors.New("session is invalid")
	}
	if auth.Browser == nil || auth.Mobile == nil || len(auth.TachyonAuthToken) == 0 {
		return nil, errors.New("session is incomplete")
	}

	client := libgm.NewClient(auth, nil, p.logger, exhttp.SensibleClientSettings)
	// Pooled sessions outlive the HTTP request that opened them; tie the
	// long-polling loop to a session-scoped context cancelled in Close().
	sessionCtx, sessionCancel := context.WithCancel(context.Background())
	sess := &libGMSession{client: client, cancel: sessionCancel, logger: p.logger}
	if err := connectAndWaitForSessionWithEvents(ctx, sessionCtx, client, 30*time.Second, sess.handleLiveEvent); err != nil {
		client.Disconnect()
		sessionCancel()
		return nil, err
	}
	return sess, nil
}

func (s *libGMSession) handleLiveEvent(event any) {
	switch value := event.(type) {
	case *events.ListenFatalError:
		s.dead.Store(true)
		if value != nil && value.Error != nil {
			s.logger.Warn().Err(value.Error).Msg("Google Messages listener encountered fatal error; marking session dead")
		}
		return
	case *gmproto.Conversation:
		if value == nil {
			return
		}
		rawID := value.GetConversationID()
		if strings.TrimSpace(rawID) == "" {
			return
		}
		s.liveMu.Lock()
		defer s.liveMu.Unlock()
		if isSpamOrDeletedConversation(value) {
			delete(s.convCache, rawID)
			delete(s.liveThreads, rawID)
			return
		}
		archived := isArchivedConversation(value, gmproto.ListConversationsRequest_UNKNOWN)
		s.putConvCacheLocked(rawID, value, archived)
		if thread, ok := normalizeConversation(value, archived); ok {
			thread.authoritativeStatus = true
			if s.liveThreads == nil {
				s.liveThreads = make(map[string]conversationThread)
			}
			s.liveThreads[rawID] = thread
			s.trimLiveThreadsLocked()
		}
	case *libgm.WrappedMessage:
		if value == nil || value.Message == nil || value.IsOld {
			return
		}
		convID := value.Message.GetConversationID()
		if strings.TrimSpace(convID) == "" {
			return
		}
		s.liveMu.Lock()
		defer s.liveMu.Unlock()
		var conv *gmproto.Conversation
		var archived bool
		var authoritative bool
		if cached, ok := s.convCache[convID]; ok {
			if isSpamOrDeletedConversation(cached.conv) {
				return
			}
			conv = cached.conv
			archived = cached.archived
			authoritative = true
		} else {
			conv = &gmproto.Conversation{ConversationID: convID}
		}
		normalized, ok := normalizeMessage(value.Message, conv, archived)
		if !ok {
			return
		}
		if s.liveMessages == nil {
			s.liveMessages = make(map[string]rawMessage)
		}
		s.liveMessages[normalized.MessageID] = normalized
		s.trimLiveMessagesLocked()
		if existing, ok := s.liveThreads[convID]; ok {
			if normalized.Timestamp.After(existing.LastMessageAt) {
				existing.LastMessageAt = normalized.Timestamp
				s.liveThreads[convID] = existing
			}
		} else {
			if s.liveThreads == nil {
				s.liveThreads = make(map[string]conversationThread)
			}
			s.liveThreads[convID] = conversationThread{
				LastMessageAt:       normalized.Timestamp,
				ThreadID:            convID,
				ThreadName:          normalized.ThreadName,
				ThreadKind:          normalized.ThreadKind,
				Archived:            normalized.ThreadArchived,
				authoritativeStatus: authoritative,
			}
			s.trimLiveThreadsLocked()
		}
	}
}

const maxLiveBufferedBytes = 8 << 20

func liveMessagePayloadBytes(msg rawMessage) int {
	total := len(msg.Text)
	for _, att := range msg.Attachments {
		total += len(att.InlineData)
	}
	return total
}

func (s *libGMSession) trimLiveMessagesLocked() {
	totalBytes := 0
	for _, msg := range s.liveMessages {
		totalBytes += liveMessagePayloadBytes(msg)
	}
	for len(s.liveMessages) > maxLiveBufferedMessages || (totalBytes > maxLiveBufferedBytes && len(s.liveMessages) > 1) {
		var oldestID string
		var oldestTS time.Time
		first := true
		for id, msg := range s.liveMessages {
			if first || msg.Timestamp.Before(oldestTS) || (msg.Timestamp.Equal(oldestTS) && id < oldestID) {
				oldestID = id
				oldestTS = msg.Timestamp
				first = false
			}
		}
		if oldestID == "" {
			break
		}
		totalBytes -= liveMessagePayloadBytes(s.liveMessages[oldestID])
		delete(s.liveMessages, oldestID)
	}
}

func (s *libGMSession) trimLiveThreadsLocked() {
	for len(s.liveThreads) > maxLiveBufferedThreads {
		var oldestID string
		var oldestTS time.Time
		first := true
		for id, thread := range s.liveThreads {
			if first || thread.LastMessageAt.Before(oldestTS) || (thread.LastMessageAt.Equal(oldestTS) && id < oldestID) {
				oldestID = id
				oldestTS = thread.LastMessageAt
				first = false
			}
		}
		if oldestID == "" {
			break
		}
		delete(s.liveThreads, oldestID)
	}
}

func (s *libGMSession) putConvCacheLocked(id string, conv *gmproto.Conversation, archived bool) {
	if s.convCache == nil {
		s.convCache = make(map[string]cachedConversation)
	}
	s.convCacheSeq++
	s.convCache[id] = cachedConversation{conv: conv, archived: archived, seq: s.convCacheSeq}
	for len(s.convCache) > maxConvCacheEntries {
		var oldestID string
		var oldestSeq uint64
		first := true
		for k, entry := range s.convCache {
			if first || entry.seq < oldestSeq || (entry.seq == oldestSeq && k < oldestID) {
				oldestID = k
				oldestSeq = entry.seq
				first = false
			}
		}
		if oldestID == "" {
			break
		}
		delete(s.convCache, oldestID)
	}
}

func (s *libGMSession) cacheConversations(byID map[string]*gmproto.Conversation, archivedByID map[string]bool) {
	if len(byID) == 0 {
		return
	}
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	for id, conv := range byID {
		s.putConvCacheLocked(id, conv, archivedByID[id])
	}
}

func (s *libGMSession) getCachedConversation(threadID string) (cachedConversation, bool) {
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	entry, ok := s.convCache[threadID]
	return entry, ok
}

func (s *libGMSession) putCachedConversation(threadID string, conv *gmproto.Conversation, archived bool) {
	if conv == nil || strings.TrimSpace(threadID) == "" {
		return
	}
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	s.putConvCacheLocked(threadID, conv, archived)
}

// peekLiveEvents returns a snapshot of up to limit buffered live messages and
// buffered live thread updates without removing them yet, so a subsequent RPC
// error cannot drop live messages. Call ackLiveEvents once the response succeeds.
func (s *libGMSession) peekLiveEvents(limit int, threadFilter string) ([]rawMessage, []conversationThread) {
	s.liveMu.Lock()
	defer s.liveMu.Unlock()

	msgs := make([]rawMessage, 0)
	if len(s.liveMessages) > 0 {
		candidates := make([]rawMessage, 0, len(s.liveMessages))
		for _, msg := range s.liveMessages {
			if threadFilter != "" && msg.ThreadID != threadFilter {
				continue
			}
			candidates = append(candidates, msg)
		}
		sortRawMessages(candidates)
		if limit > 0 && len(candidates) > limit {
			candidates = candidates[len(candidates)-limit:]
		}
		msgs = candidates
	}

	var threads []conversationThread
	if threadFilter == "" && len(s.liveThreads) > 0 {
		threads = make([]conversationThread, 0, len(s.liveThreads))
		for _, thread := range s.liveThreads {
			threads = append(threads, thread)
		}
	}
	return msgs, threads
}

func (s *libGMSession) ackLiveEvents(msgs []rawMessage, threads []conversationThread) {
	if len(msgs) == 0 && len(threads) == 0 {
		return
	}
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	for _, msg := range msgs {
		if existing, ok := s.liveMessages[msg.MessageID]; ok && existing.Timestamp.Equal(msg.Timestamp) {
			delete(s.liveMessages, msg.MessageID)
		}
	}
	for _, thread := range threads {
		if existing, ok := s.liveThreads[thread.ThreadID]; ok && !existing.LastMessageAt.After(thread.LastMessageAt) {
			delete(s.liveThreads, thread.ThreadID)
		}
	}
}

func sortRawMessages(messages []rawMessage) {
	sort.Slice(messages, func(i, j int) bool {
		if messages[i].Timestamp.Equal(messages[j].Timestamp) {
			return messages[i].MessageID < messages[j].MessageID
		}
		return messages[i].Timestamp.Before(messages[j].Timestamp)
	})
}

func mergeThreads(base []conversationThread, live []conversationThread) []conversationThread {
	if len(live) == 0 {
		return base
	}
	byID := make(map[string]int, len(base))
	out := make([]conversationThread, len(base))
	copy(out, base)
	for i, thread := range out {
		byID[thread.ThreadID] = i
	}
	for _, lt := range live {
		if idx, exists := byID[lt.ThreadID]; exists {
			if lt.LastMessageAt.After(out[idx].LastMessageAt) {
				out[idx].LastMessageAt = lt.LastMessageAt
			}
			if strings.TrimSpace(lt.ThreadName) != "" && (strings.TrimSpace(out[idx].ThreadName) == "" || out[idx].ThreadName == out[idx].ThreadID) {
				out[idx].ThreadName = lt.ThreadName
			}
			if lt.authoritativeStatus {
				out[idx].Archived = lt.Archived
			}
			continue
		}
		byID[lt.ThreadID] = len(out)
		out = append(out, lt)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Archived != out[j].Archived {
			return !out[i].Archived
		}
		return out[i].LastMessageAt.After(out[j].LastMessageAt)
	})
	return out
}

func (s *libGMSession) Close() {
	s.dead.Store(true)
	s.once.Do(func() {
		s.client.Disconnect()
		if s.cancel != nil {
			s.cancel()
		}
	})
}

// FetchThreadMessages fetches a single page of messages for one conversation on
// demand (no 30-day history cutoff), used when a user taps a conversation or
// scrolls up for older history. Runs outside syncMu so background sync never
// stalls a user-opened conversation.
func (s *libGMSession) FetchThreadMessages(ctx context.Context, threadID, rawCursor string, limit int) ([]rawMessage, *conversationThread, string, bool, error) {
	s.mu.Lock()
	client := s.client
	s.mu.Unlock()
	if client == nil {
		return nil, nil, "", false, errors.New("session is closed")
	}

	threadID = strings.TrimSpace(threadID)
	if threadID == "" {
		return nil, nil, "", false, errors.New("threadId is required")
	}
	if limit <= 0 {
		limit = messagePageSize
	}
	if limit > maxThreadMessagesLimit {
		limit = maxThreadMessagesLimit
	}
	messageCursor, err := decodeMessageCursor(rawCursor)
	if err != nil {
		return nil, nil, "", false, err
	}

	s.activeThreadFetches.Add(1)
	defer s.activeThreadFetches.Add(-1)

	var conv *gmproto.Conversation
	var archived bool
	var response *gmproto.ListMessagesResponse
	if cached, ok := s.getCachedConversation(threadID); ok && cached.conv != nil {
		conv = cached.conv
		archived = cached.archived
		if isSpamOrDeletedConversation(conv) {
			return []rawMessage{}, nil, "", false, nil
		}
		response, err = client.FetchMessages(ctx, threadID, int64(limit), messageCursor)
		if err != nil {
			return nil, nil, "", false, classifyRateLimit(fmt.Errorf("fetch messages for %s: %w", threadID, err))
		}
	} else {
		// On a conversation-cache miss, issue GetConversation and FetchMessages
		// concurrently so opening an uncached thread pays one phone RTT instead of two.
		var (
			convErr error
			msgErr  error
			wg      sync.WaitGroup
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			conv, convErr = client.GetConversation(ctx, threadID)
		}()
		go func() {
			defer wg.Done()
			response, msgErr = client.FetchMessages(ctx, threadID, int64(limit), messageCursor)
		}()
		wg.Wait()
		if convErr != nil {
			return nil, nil, "", false, classifyRateLimit(fmt.Errorf("get conversation %s: %w", threadID, convErr))
		}
		if conv != nil {
			archived = isArchivedConversation(conv, gmproto.ListConversationsRequest_UNKNOWN)
			s.putCachedConversation(threadID, conv, archived)
		}
		if conv == nil {
			conv = &gmproto.Conversation{ConversationID: threadID}
		}
		if isSpamOrDeletedConversation(conv) {
			return []rawMessage{}, nil, "", false, nil
		}
		if msgErr != nil {
			return nil, nil, "", false, classifyRateLimit(fmt.Errorf("fetch messages for %s: %w", threadID, msgErr))
		}
	}

	messages := make([]rawMessage, 0, limit)
	seen := make(map[string]struct{}, limit)
	for _, message := range response.GetMessages() {
		normalized, ok := normalizeMessage(message, conv, archived)
		if !ok {
			continue
		}
		if _, dup := seen[normalized.MessageID]; dup {
			continue
		}
		seen[normalized.MessageID] = struct{}{}
		messages = append(messages, normalized)
	}
	// When loading the latest page (no cursor), merge any live long-poll messages
	// buffered for this thread up to remaining page capacity so newly arriving
	// messages appear immediately without evicting older RPC messages past nextCursor.
	var deliveredLive []rawMessage
	if rawCursor == "" && len(messages) < limit {
		peekedLive, _ := s.peekLiveEvents(limit-len(messages), threadID)
		for _, msg := range peekedLive {
			if _, dup := seen[msg.MessageID]; dup {
				deliveredLive = append(deliveredLive, msg)
				continue
			}
			if len(messages) >= limit {
				break
			}
			seen[msg.MessageID] = struct{}{}
			messages = append(messages, msg)
			deliveredLive = append(deliveredLive, msg)
		}
	}
	sortRawMessages(messages)

	nextCursor, hasMore, err := encodeMessageCursor(response.GetCursor())
	if err != nil {
		return nil, nil, "", false, err
	}
	if rawCursor != "" && nextCursor == rawCursor {
		nextCursor = ""
		hasMore = false
	}
	s.ackLiveEvents(deliveredLive, nil)
	var threadPtr *conversationThread
	if thread, ok := normalizeConversation(conv, archived); ok {
		threadPtr = &thread
	}
	return messages, threadPtr, nextCursor, hasMore, nil
}

func (s *libGMSession) Sync(ctx context.Context, cursor syncCursor, since *time.Time, limit int, mode string) ([]rawMessage, []conversationThread, syncCursor, error) {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()

	s.mu.Lock()
	client := s.client
	s.mu.Unlock()
	if client == nil {
		return nil, nil, cursor, errors.New("session is closed")
	}

	nowMicros := time.Now().UTC().UnixMicro()

	// Catalog-only mode: return the full contacts/conversations catalog plus any
	// buffered live push messages without crawling message history for 200 threads.
	if mode == syncModeCatalog {
		conversations, byID, archivedByID, droppedSpam, err := s.listConversations(ctx, client, true)
		if err != nil {
			return nil, nil, cursor, classifyRateLimit(err)
		}
		s.cacheConversations(byID, archivedByID)
		threads := buildConversationThreads(conversations, archivedByID)
		liveMsgs, liveThreads := s.peekLiveEvents(limit, "")
		threads = mergeThreads(threads, liveThreads)
		if cursor.Version == 0 {
			// Leave AfterMicros unset so a subsequent default-mode sync can still
			// select its intended history window or supplied since value.
			cursor = syncCursor{Version: cursorVersion, Phase: cursorPhaseLive}
		}
		s.ackLiveEvents(liveMsgs, liveThreads)
		s.logger.Info().
			Int("listed_conversations", len(conversations)).
			Int("dropped_spam_conversations", droppedSpam).
			Int("catalog_threads", len(threads)).
			Int("live_messages", len(liveMsgs)).
			Str("sync_mode", mode).
			Msg("prepared Google Messages catalog sync")
		return liveMsgs, threads, cursor, nil
	}

	// Live delta mode: list INBOX only (1 RPC instead of 2), drain live push
	// events, and check only recently active inbox threads within a small budget.
	if mode == syncModeLive {
		conversations, byID, archivedByID, droppedSpam, err := s.listConversations(ctx, client, false)
		if err != nil {
			return nil, nil, cursor, classifyRateLimit(err)
		}
		s.cacheConversations(byID, archivedByID)
		threads := buildConversationThreads(conversations, archivedByID)
		liveMsgs, liveThreads := s.peekLiveEvents(limit, "")
		threads = mergeThreads(threads, liveThreads)

		sinceMicros := nowMicros - liveOverlap.Microseconds()
		highWaterMicros := nowMicros
		var queue []string
		convIdx := 0
		resumeMsgCursor := ""
		if cursor.Phase == cursorPhaseLive && len(cursor.ConversationIDs) > 0 && cursor.SinceMicros > 0 {
			sinceMicros = cursor.SinceMicros
			if cursor.HighWaterMicros > 0 {
				highWaterMicros = cursor.HighWaterMicros
			}
			queue = cursor.ConversationIDs
			convIdx = max(0, min(cursor.ConversationIndex, len(queue)))
			resumeMsgCursor = cursor.MessageCursor
		} else {
			if cursor.Phase == cursorPhaseLive && cursor.AfterMicros > 0 {
				sinceMicros = cursor.AfterMicros - liveOverlap.Microseconds()
			} else if since != nil {
				sinceMicros = since.UTC().UnixMicro()
			}
			eligible := make([]*gmproto.Conversation, 0, len(conversations))
			for _, conversation := range conversations {
				if conversation.GetLastMessageTimestamp() < sinceMicros {
					continue
				}
				eligible = append(eligible, conversation)
			}
			// Sort oldest-first within the live window so if more than
			// maxCursorConversationIDs conversations are eligible, clamping
			// highWaterMicros to the earliest omitted conversation guarantees
			// the next tick picks up the remaining newer ones without skips.
			sort.SliceStable(eligible, func(i, j int) bool {
				return eligible[i].GetLastMessageTimestamp() < eligible[j].GetLastMessageTimestamp()
			})
			if len(eligible) > maxCursorConversationIDs {
				omittedTS := eligible[maxCursorConversationIDs].GetLastMessageTimestamp()
				if omittedTS > 0 && omittedTS < highWaterMicros {
					highWaterMicros = omittedTS
				}
				eligible = eligible[:maxCursorConversationIDs]
			}
			queue = make([]string, 0, len(eligible))
			for _, conversation := range eligible {
				queue = append(queue, conversation.GetConversationID())
			}
		}

		messages := make([]rawMessage, 0, min(limit, max(len(liveMsgs), 32)))
		seen := make(map[string]struct{}, limit)
		deliveredLive := make([]rawMessage, 0, len(liveMsgs))
		allChecked := true
		for _, msg := range liveMsgs {
			if len(messages) >= limit {
				allChecked = false
				break
			}
			if _, dup := seen[msg.MessageID]; dup {
				deliveredLive = append(deliveredLive, msg)
				continue
			}
			seen[msg.MessageID] = struct{}{}
			messages = append(messages, msg)
			deliveredLive = append(deliveredLive, msg)
		}

		protocolCalls := 0
		for convIdx < len(queue) {
			// Yield remaining live-sync fetches to any interactive user thread fetch
			// so tapping a conversation immediately wins phone RPC bandwidth.
			if s.activeThreadFetches.Load() > 0 {
				allChecked = false
				break
			}
			cid := queue[convIdx]
			conversation, ok := byID[cid]
			if !ok {
				if protocolCalls >= maxLiveProtocolCalls {
					allChecked = false
					break
				}
				fetchedConv, getErr := client.GetConversation(ctx, cid)
				if getErr != nil {
					return nil, threads, cursor, classifyRateLimit(fmt.Errorf("get conversation %s: %w", cid, getErr))
				}
				protocolCalls++
				if fetchedConv == nil || isSpamOrDeletedConversation(fetchedConv) {
					convIdx++
					resumeMsgCursor = ""
					continue
				}
				conversation = fetchedConv
				archivedByID[cid] = isArchivedConversation(fetchedConv, gmproto.ListConversationsRequest_UNKNOWN)
			}
			var pageCursor *gmproto.Cursor
			prevEncodedCursor := resumeMsgCursor
			if resumeMsgCursor != "" {
				decoded, decErr := decodeMessageCursor(resumeMsgCursor)
				if decErr != nil {
					return nil, threads, cursor, decErr
				}
				pageCursor = decoded
			}
			for {
				if s.activeThreadFetches.Load() > 0 || len(messages) >= limit || protocolCalls >= maxLiveProtocolCalls {
					allChecked = false
					resumeMsgCursor = prevEncodedCursor
					break
				}
				count := int64(min(messagePageSize, limit-len(messages)))
				response, err := client.FetchMessages(ctx, cid, count, pageCursor)
				if err != nil {
					return nil, threads, cursor, classifyRateLimit(fmt.Errorf("fetch messages for %s: %w", cid, err))
				}
				protocolCalls++
				rawPage := response.GetMessages()
				oldestPageTS := int64(0)
				hitLimitMidPage := false
				for i, message := range rawPage {
					ts := message.GetTimestamp()
					if ts > 0 && (oldestPageTS == 0 || ts < oldestPageTS) {
						oldestPageTS = ts
					}
					if ts < sinceMicros {
						continue
					}
					normalized, ok := normalizeMessage(message, conversation, archivedByID[cid])
					if !ok {
						continue
					}
					if _, dup := seen[normalized.MessageID]; dup {
						continue
					}
					seen[normalized.MessageID] = struct{}{}
					messages = append(messages, normalized)
					if len(messages) == limit {
						for _, rem := range rawPage[i+1:] {
							if rem.GetTimestamp() >= sinceMicros {
								hitLimitMidPage = true
								break
							}
						}
						break
					}
				}
				if hitLimitMidPage {
					allChecked = false
					resumeMsgCursor = prevEncodedCursor
					break
				}
				nextPageCursor := response.GetCursor()
				nextEncodedCursor, pageHasMore, encodeErr := encodeMessageCursor(nextPageCursor)
				if encodeErr != nil {
					allChecked = false
					resumeMsgCursor = prevEncodedCursor
					break
				}
				if !pageHasMore || len(rawPage) == 0 || (oldestPageTS > 0 && oldestPageTS < sinceMicros) {
					break
				}
				if nextEncodedCursor != "" && nextEncodedCursor == prevEncodedCursor {
					break
				}
				prevEncodedCursor = nextEncodedCursor
				pageCursor = nextPageCursor
			}
			if !allChecked {
				break
			}
			convIdx++
			resumeMsgCursor = ""
		}
		sortRawMessages(messages)
		if cursor.Phase != cursorPhaseBatch {
			if allChecked {
				cursor = syncCursor{Version: cursorVersion, Phase: cursorPhaseLive, AfterMicros: highWaterMicros}
			} else {
				after := cursor.AfterMicros
				if cursor.Version == 0 {
					after = sinceMicros
				}
				remaining := queue[convIdx:]
				candidate := syncCursor{
					Version:           cursorVersion,
					Phase:             cursorPhaseLive,
					AfterMicros:       after,
					SinceMicros:       sinceMicros,
					HighWaterMicros:   highWaterMicros,
					ConversationIDs:   remaining,
					ConversationIndex: 0,
					MessageCursor:     resumeMsgCursor,
				}
				// Ensure the serialized live resume cursor stays within maxCursorBytes.
				// If trimming is required, clamp HighWaterMicros to the earliest trimmed
				// conversation so nothing trimmed is skipped on the following tick.
				for len(candidate.ConversationIDs) > 1 {
					if _, encErr := encodeCursor(candidate); encErr == nil {
						break
					}
					droppedID := candidate.ConversationIDs[len(candidate.ConversationIDs)-1]
					if droppedConv := byID[droppedID]; droppedConv != nil {
						if ts := droppedConv.GetLastMessageTimestamp(); ts > 0 && ts < candidate.HighWaterMicros {
							candidate.HighWaterMicros = ts
						}
					}
					candidate.ConversationIDs = candidate.ConversationIDs[:len(candidate.ConversationIDs)-1]
				}
				cursor = candidate
			}
		}
		s.ackLiveEvents(deliveredLive, liveThreads)
		s.logger.Info().
			Int("listed_conversations", len(conversations)).
			Int("dropped_spam_conversations", droppedSpam).
			Int("protocol_calls", protocolCalls).
			Int("messages", len(messages)).
			Str("sync_mode", mode).
			Msg("completed Google Messages live sync")
		return messages, threads, cursor, nil
	}

	conversations, byID, archivedByID, droppedSpam, err := s.listConversations(ctx, client, true)
	if err != nil {
		return nil, nil, cursor, classifyRateLimit(err)
	}
	s.cacheConversations(byID, archivedByID)
	threads := buildConversationThreads(conversations, archivedByID)
	archivedCount := 0
	for _, conversation := range conversations {
		if archivedByID[conversation.GetConversationID()] {
			archivedCount++
		}
	}
	liveMsgs, liveThreads := s.peekLiveEvents(limit, "")
	threads = mergeThreads(threads, liveThreads)

	if cursor.Version == 0 || cursor.Phase == cursorPhaseLive {
		sinceMicros := nowMicros - defaultHistoryWindow.Microseconds()
		if cursor.Phase == cursorPhaseLive && cursor.AfterMicros > 0 {
			sinceMicros = cursor.AfterMicros - liveOverlap.Microseconds()
		} else if since != nil {
			sinceMicros = since.UTC().UnixMicro()
		}
		ids := make([]string, 0, len(conversations))
		var archivedIDs []string
		for _, conversation := range conversations {
			// Skip conversations whose latest message is already older than the
			// history window so initial backfill does not waste RPCs on ancient
			// threads. Every conversation is still returned in threads[] and can
			// be fetched on demand via /v1/thread-messages when tapped.
			if lastTS := conversation.GetLastMessageTimestamp(); lastTS > 0 && lastTS < sinceMicros {
				continue
			}
			cid := conversation.GetConversationID()
			ids = append(ids, cid)
			if archivedByID[cid] {
				archivedIDs = append(archivedIDs, cid)
			}
		}
		cursor = syncCursor{
			Version: cursorVersion, Phase: cursorPhaseBatch, SinceMicros: sinceMicros,
			HighWaterMicros: nowMicros, ConversationIDs: ids, ArchivedIDs: archivedIDs,
		}
	}
	cursorPhase := cursor.Phase
	cursorConversations := len(cursor.ConversationIDs)

	messages := make([]rawMessage, 0, limit)
	seen := make(map[string]struct{}, limit)
	deliveredLive := make([]rawMessage, 0, len(liveMsgs))
	for _, msg := range liveMsgs {
		if len(messages) >= limit {
			break
		}
		if _, dup := seen[msg.MessageID]; dup {
			deliveredLive = append(deliveredLive, msg)
			continue
		}
		seen[msg.MessageID] = struct{}{}
		messages = append(messages, msg)
		deliveredLive = append(deliveredLive, msg)
	}

	protocolCalls := 0
	// During a multi-page batch backfill, check a bounded number of inbox
	// conversations that received new messages after HighWaterMicros so fresh
	// activity is never starved behind an older backfill queue.
	if cursor.Phase == cursorPhaseBatch && cursor.HighWaterMicros > 0 && cursor.ConversationIndex > 0 {
		freshChecked := 0
		for _, conversation := range conversations {
			cid := conversation.GetConversationID()
			if archivedByID[cid] || conversation.GetLastMessageTimestamp() <= cursor.HighWaterMicros {
				continue
			}
			if s.activeThreadFetches.Load() > 0 || freshChecked >= maxBatchFreshInboxChecks || len(messages) >= limit || protocolCalls >= maxProtocolCallsPerSync {
				break
			}
			count := int64(min(messagePageSize, limit-len(messages)))
			response, err := client.FetchMessages(ctx, cid, count, nil)
			if err != nil {
				return nil, threads, cursor, classifyRateLimit(fmt.Errorf("fetch messages for %s: %w", cid, err))
			}
			protocolCalls++
			freshChecked++
			for _, message := range response.GetMessages() {
				if message.GetTimestamp() < cursor.HighWaterMicros-liveOverlap.Microseconds() {
					continue
				}
				normalized, ok := normalizeMessage(message, conversation, false)
				if !ok {
					continue
				}
				if _, dup := seen[normalized.MessageID]; dup {
					continue
				}
				seen[normalized.MessageID] = struct{}{}
				messages = append(messages, normalized)
				if len(messages) == limit {
					break
				}
			}
		}
	}

	for cursor.ConversationIndex < len(cursor.ConversationIDs) && len(messages) < limit && protocolCalls < maxProtocolCallsPerSync && s.activeThreadFetches.Load() == 0 {
		conversationID := cursor.ConversationIDs[cursor.ConversationIndex]
		conversation := byID[conversationID]
		archived := archivedByID[conversationID]
		if conversation == nil {
			conversation, err = client.GetConversation(ctx, conversationID)
			protocolCalls++
			if err != nil {
				return nil, threads, cursor, classifyRateLimit(fmt.Errorf("get conversation %s: %w", conversationID, err))
			}
			archived = isArchivedConversation(conversation, gmproto.ListConversationsRequest_UNKNOWN) || cursor.isArchived(conversationID)
		}
		if isSpamOrDeletedConversation(conversation) {
			droppedSpam++
			cursor.ConversationIndex++
			cursor.MessageCursor = ""
			cursor.MessagePageSkipIDs = nil
			continue
		}
		messageCursor, err := decodeMessageCursor(cursor.MessageCursor)
		if err != nil {
			return nil, threads, cursor, err
		}
		skipSet := make(map[string]struct{}, len(cursor.MessagePageSkipIDs))
		for _, token := range cursor.MessagePageSkipIDs {
			skipSet[token] = struct{}{}
		}
		count := int64(min(messagePageSize, limit-len(messages)+len(skipSet)))
		response, err := client.FetchMessages(ctx, conversationID, count, messageCursor)
		if err != nil {
			return nil, threads, cursor, classifyRateLimit(fmt.Errorf("fetch messages for %s: %w", conversationID, err))
		}
		protocolCalls++
		oldestReached := false
		hitLimitMidPage := false
		rawPage := response.GetMessages()
		retainedSkip := make([]string, 0, len(rawPage))
		retainedSet := make(map[string]struct{}, len(rawPage))
		addRetained := func(token string) {
			if _, exists := retainedSet[token]; exists {
				return
			}
			retainedSet[token] = struct{}{}
			retainedSkip = append(retainedSkip, token)
		}
		for i, message := range rawPage {
			if message.GetTimestamp() < cursor.SinceMicros {
				oldestReached = true
				continue
			}
			normalized, ok := normalizeMessage(message, conversation, archived)
			if !ok {
				continue
			}
			tok := pageSkipToken(normalized.MessageID)
			if _, skipped := skipSet[tok]; skipped {
				addRetained(tok)
				continue
			}
			if _, duplicate := seen[normalized.MessageID]; duplicate {
				continue
			}
			seen[normalized.MessageID] = struct{}{}
			messages = append(messages, normalized)
			addRetained(tok)
			if len(messages) == limit {
				for _, rem := range rawPage[i+1:] {
					if rem.GetTimestamp() < cursor.SinceMicros {
						continue
					}
					remNorm, remOK := normalizeMessage(rem, conversation, archived)
					if !remOK {
						continue
					}
					remTok := pageSkipToken(remNorm.MessageID)
					if _, skipped := skipSet[remTok]; skipped {
						addRetained(remTok)
						continue
					}
					if _, dup := seen[remNorm.MessageID]; dup {
						continue
					}
					hitLimitMidPage = true
					break
				}
				break
			}
		}
		if hitLimitMidPage {
			if len(retainedSkip) > maxCursorPageSkipIDs {
				return nil, threads, cursor, fmt.Errorf("sync page for %s exceeded resume cursor budget", conversationID)
			}
			// Keep cursor.MessageCursor at the start of this page and record compact
			// 128-bit digests of only the delivered IDs still present on this page so
			// resumed syncs stay bounded under maxCursorBytes and survive page shifts.
			cursor.MessagePageSkipIDs = retainedSkip
			break
		}
		cursor.MessagePageSkipIDs = nil

		nextMessageCursor, hasMore, err := encodeMessageCursor(response.GetCursor())
		if err != nil {
			return nil, threads, cursor, err
		}
		if hasMore && !oldestReached && len(rawPage) > 0 && nextMessageCursor != cursor.MessageCursor {
			cursor.MessageCursor = nextMessageCursor
			if len(messages) == limit || protocolCalls >= maxProtocolCallsPerSync {
				break
			}
			continue
		}
		cursor.ConversationIndex++
		cursor.MessageCursor = ""
		cursor.MessagePageSkipIDs = nil
	}
	s.logger.Info().
		Int("listed_conversations", len(conversations)).
		Int("archived_conversations", archivedCount).
		Int("dropped_spam_conversations", droppedSpam).
		Int("catalog_threads", len(threads)).
		Int("cursor_conversations", cursorConversations).
		Str("cursor_phase", cursorPhase).
		Msg("prepared Google Messages sync catalog")

	sortRawMessages(messages)
	s.ackLiveEvents(deliveredLive, liveThreads)
	if cursor.ConversationIndex >= len(cursor.ConversationIDs) {
		cursor = syncCursor{Version: cursorVersion, Phase: cursorPhaseLive, AfterMicros: cursor.HighWaterMicros}
	}
	return messages, threads, cursor, nil
}

func buildConversationThreads(conversations []*gmproto.Conversation, archivedByID map[string]bool) []conversationThread {
	threads := make([]conversationThread, 0, len(conversations))
	for _, conversation := range conversations {
		if thread, ok := normalizeConversation(conversation, archivedByID[conversation.GetConversationID()]); ok {
			threads = append(threads, thread)
		}
	}
	return threads
}

func (s *libGMSession) listConversations(ctx context.Context, client gmSyncClient, includeArchive bool) ([]*gmproto.Conversation, map[string]*gmproto.Conversation, map[string]bool, int, error) {
	folders := []gmproto.ListConversationsRequest_Folder{
		gmproto.ListConversationsRequest_INBOX,
	}
	if includeArchive {
		folders = append(folders, gmproto.ListConversationsRequest_ARCHIVE)
	}
	responses := make([]*gmproto.ListConversationsResponse, len(folders))
	if includeArchive && s.listedOnce {
		// Once the first ListConversations call has initialized libgm's
		// conversationsFetchedOnce flag, INBOX and ARCHIVE queries can run concurrently.
		errs := make([]error, len(folders))
		var wg sync.WaitGroup
		wg.Add(len(folders))
		for i, folder := range folders {
			go func(idx int, f gmproto.ListConversationsRequest_Folder) {
				defer wg.Done()
				resp, err := client.ListConversations(ctx, &gmproto.ListConversationsRequest{
					Count:  conversationPageSize,
					Folder: f,
				})
				responses[idx] = resp
				errs[idx] = err
			}(i, folder)
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				return nil, nil, nil, 0, fmt.Errorf("list %s conversations: %w", folders[i].String(), err)
			}
		}
	} else {
		for i, folder := range folders {
			resp, err := client.ListConversations(ctx, &gmproto.ListConversationsRequest{
				Count:  conversationPageSize,
				Folder: folder,
			})
			if err != nil {
				return nil, nil, nil, 0, fmt.Errorf("list %s conversations: %w", folder.String(), err)
			}
			responses[i] = resp
			s.listedOnce = true
		}
	}
	seenTrimmed := make(map[string]struct{})
	byID := make(map[string]*gmproto.Conversation)
	archivedByID := make(map[string]bool)
	droppedSpam := 0
	for i, folder := range folders {
		for _, conversation := range responses[i].GetConversations() {
			if isSpamOrDeletedConversation(conversation) {
				droppedSpam++
				continue
			}
			rawID := conversation.GetConversationID()
			trimmedID := strings.TrimSpace(rawID)
			if trimmedID == "" {
				continue
			}
			// INBOX is processed first; never let a stale ARCHIVE listing
			// overwrite an active inbox conversation.
			if _, exists := seenTrimmed[trimmedID]; exists {
				continue
			}
			seenTrimmed[trimmedID] = struct{}{}
			byID[rawID] = conversation
			archivedByID[rawID] = isArchivedConversation(conversation, folder)
		}
	}
	conversations := make([]*gmproto.Conversation, 0, len(byID))
	for _, conversation := range byID {
		conversations = append(conversations, conversation)
	}
	// Prioritize active inbox conversations ahead of archived ones so active
	// threads sync first during backfill.
	sort.Slice(conversations, func(i, j int) bool {
		iArchived := archivedByID[conversations[i].GetConversationID()]
		jArchived := archivedByID[conversations[j].GetConversationID()]
		if iArchived != jArchived {
			return !iArchived
		}
		return conversations[i].GetLastMessageTimestamp() > conversations[j].GetLastMessageTimestamp()
	})
	if len(conversations) > maxCursorConversationIDs {
		conversations = conversations[:maxCursorConversationIDs]
	}
	return conversations, byID, archivedByID, droppedSpam, nil
}

const (
	maxDownloadMediaBytes   = 25 << 20
	maxSendAttachmentBytes  = 10 << 20
	maxSendTotalBytes       = 25 << 20
	maxSendAttachments      = 5
	mediaDownloadTimeout    = 90 * time.Second
)

func (s *libGMSession) DownloadMedia(ctx context.Context, mediaID string, decryptionKey []byte) ([]byte, error) {
	s.mu.Lock()
	client := s.client
	s.mu.Unlock()
	if client == nil {
		return nil, errors.New("session is closed")
	}
	dlCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		dlCtx, cancel = context.WithTimeout(ctx, mediaDownloadTimeout)
		defer cancel()
	}
	reader, err := client.DownloadMedia(dlCtx, mediaID, decryptionKey)
	if err != nil {
		return nil, classifyRateLimit(fmt.Errorf("download media: %w", err))
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(io.LimitReader(reader, maxDownloadMediaBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read media: %w", err)
	}
	if len(data) > maxDownloadMediaBytes {
		return nil, errors.New("media exceeds maximum 25 MiB download limit")
	}
	return data, nil
}

func (s *libGMSession) Send(ctx context.Context, threadID, text string, attachments []sendAttachment) (rawMessage, error) {
	type decodedAttachment struct {
		raw      []byte
		fileName string
		mimeType string
	}
	if len(attachments) > maxSendAttachments {
		return rawMessage{}, fmt.Errorf("at most %d attachments are allowed", maxSendAttachments)
	}
	decoded := make([]decodedAttachment, 0, len(attachments))
	var totalBytes int
	for _, att := range attachments {
		rawBytes := att.rawBytes
		if len(rawBytes) == 0 {
			var decErr error
			rawBytes, decErr = base64.StdEncoding.DecodeString(strings.TrimSpace(att.Data))
			if decErr != nil || len(rawBytes) == 0 {
				return rawMessage{}, errors.New("attachment data must be non-empty base64")
			}
		}
		if len(rawBytes) > maxSendAttachmentBytes {
			return rawMessage{}, errors.New("attachment exceeds maximum 10 MiB upload limit")
		}
		totalBytes += len(rawBytes)
		if totalBytes > maxSendTotalBytes {
			return rawMessage{}, errors.New("attachments exceed maximum 25 MiB total upload limit")
		}
		mimeType := strings.TrimSpace(att.ContentType)
		if mimeType == "" {
			mimeType = http.DetectContentType(rawBytes)
		}
		fileName := strings.TrimSpace(att.Name)
		if fileName == "" {
			fileName = "attachment"
		}
		decoded = append(decoded, decodedAttachment{raw: rawBytes, fileName: fileName, mimeType: mimeType})
	}

	s.mu.Lock()
	client := s.client
	s.mu.Unlock()
	if client == nil {
		return rawMessage{}, errors.New("session is closed")
	}

	// Upload media outside s.mu so slow multi-MB transfers do not stall Sync or FetchThreadMessages.
	var messageInfos []*gmproto.MessageInfo
	var normalizedAttachments []attachment
	for _, att := range decoded {
		uploaded, upErr := client.UploadMedia(ctx, att.raw, att.fileName, att.mimeType)
		if upErr != nil {
			return rawMessage{}, classifyRateLimit(fmt.Errorf("upload media: %w", upErr))
		}
		if uploaded == nil {
			return rawMessage{}, errors.New("upload media returned no content")
		}
		messageInfos = append(messageInfos, &gmproto.MessageInfo{
			Data: &gmproto.MessageInfo_MediaContent{MediaContent: uploaded},
		})
		if norm, ok := normalizeMediaContent(uploaded); ok {
			normalizedAttachments = append(normalizedAttachments, norm)
		}
	}
	if strings.TrimSpace(text) != "" {
		messageInfos = append(messageInfos, &gmproto.MessageInfo{
			Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: text}},
		})
	}
	if len(messageInfos) == 0 {
		return rawMessage{}, errors.New("text or attachment is required")
	}

	// Fetch conversation metadata outside s.mu so slow network RPCs never stall
	// concurrent Sync or FetchThreadMessages calls.
	conversation, err := client.GetConversation(ctx, threadID)
	if err != nil {
		return rawMessage{}, classifyRateLimit(fmt.Errorf("get conversation: %w", err))
	}
	participantID, sim := selfParticipant(conversation)
	tmpID := "ditto_" + uuid.NewString()

	payload := &gmproto.SendMessageRequest{
		ConversationID: threadID,
		MessagePayload: &gmproto.MessagePayload{
			TmpID: tmpID, ConversationID: threadID, ParticipantID: participantID, TmpID2: tmpID,
			MessageInfo: messageInfos,
		},
		SIMPayload: sim,
		TmpID:      tmpID,
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client == nil {
		return rawMessage{}, errors.New("session is closed")
	}
	response, err := s.client.SendMessage(ctx, payload)
	if err != nil {
		return rawMessage{}, classifyRateLimit(err)
	}
	if response.GetStatus() != gmproto.SendMessageResponse_SUCCESS {
		return rawMessage{}, fmt.Errorf("phone rejected send with status %s", response.GetStatus().String())
	}
	threadKind := "dm"
	if conversation.GetIsGroupChat() {
		threadKind = "group"
	}
	return rawMessage{
		Timestamp: time.Now().UTC(), ThreadID: threadID, ThreadName: threadName(conversation), ThreadKind: threadKind,
		SenderID: participantID, SenderName: "You", Text: text, MessageID: tmpID, Attachments: normalizedAttachments, IsFromSelf: true,
		ThreadArchived: isArchivedConversation(conversation, gmproto.ListConversationsRequest_UNKNOWN),
	}, nil
}

// botGuardTokenField is the special cookies entry carrying the BotGuard
// attestation blob generated by the client webview (upstream convention). It is
// not a real Google cookie, so it is stripped before the jar is applied.
const botGuardTokenField = "botguard_token"

// pairingCookies returns the real cookies for the auth jar, excluding the
// special BotGuard token entry.
func pairingCookies(cookies map[string]string) map[string]string {
	jar := cloneCookies(cookies)
	delete(jar, botGuardTokenField)
	return jar
}

// parseBotGuardToken decodes the optional BotGuard attestation entry. A missing
// entry yields a nil token, matching pairing before attestation was required.
func parseBotGuardToken(cookies map[string]string) (*libgm.BotGuardToken, error) {
	token, err := libgm.ParseBotGuardToken(cookies[botGuardTokenField])
	if err != nil {
		return nil, fmt.Errorf("parse BotGuard token: %w", err)
	}
	return token, nil
}

func cloneCookies(cookies map[string]string) map[string]string {
	cloned := make(map[string]string, len(cookies))
	for key, value := range cookies {
		cloned[key] = value
	}
	return cloned
}

func decodeMessageCursor(value string) (*gmproto.Cursor, error) {
	if value == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || len(raw) > 16<<10 {
		return nil, errors.New("message cursor is invalid")
	}
	var cursor gmproto.Cursor
	if err := proto.Unmarshal(raw, &cursor); err != nil {
		return nil, errors.New("message cursor is invalid")
	}
	return &cursor, nil
}

func encodeMessageCursor(cursor *gmproto.Cursor) (string, bool, error) {
	if cursor == nil || proto.Size(cursor) == 0 {
		return "", false, nil
	}
	raw, err := proto.Marshal(cursor)
	if err != nil {
		return "", false, fmt.Errorf("encode message cursor: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw), true, nil
}
