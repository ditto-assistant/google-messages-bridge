package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-gmessages/pkg/libgm"
)

const testToken = "0123456789abcdef0123456789abcdef"

type fakeProtocol struct {
	pair        pairing
	startErr    error
	session     bridgeSession
	lastMethod  pairingMethod
	lastCookies map[string]string
}

func (p *fakeProtocol) StartPairing(_ context.Context, method pairingMethod, cookies map[string]string) (pairing, error) {
	p.lastMethod = method
	p.lastCookies = cloneCookies(cookies)
	if p.startErr != nil {
		return nil, p.startErr
	}
	return p.pair, nil
}

func (p *fakeProtocol) OpenSession(context.Context, string) (bridgeSession, error) {
	return p.session, nil
}

type fakePairing struct {
	challenge pairingChallenge
	waitErr   error
}

func (p *fakePairing) Challenge() pairingChallenge {
	if p.challenge.Kind == "" {
		return pairingChallenge{Kind: "qr", Prompt: "qr-payload"}
	}
	return p.challenge
}
func (p *fakePairing) Wait(context.Context) (string, string, error) {
	if p.waitErr != nil {
		return "", "", p.waitErr
	}
	return "paired-session", "Pixel", nil
}
func (*fakePairing) Close() {}

type fakeSession struct {
	lastSyncMode        string
	syncErr             error
	threadErr           error
	mediaErr            error
	mediaBytes          []byte
	lastMediaID         string
	lastDecryptionKey   []byte
	lastSendAttachments []sendAttachment
	lastThreadID        string
	lastCursor          string
	lastLimit           int
}

func (f *fakeSession) Sync(_ context.Context, _ syncCursor, _ *time.Time, _ int, mode string) ([]rawMessage, []conversationThread, syncCursor, error) {
	f.lastSyncMode = mode
	if f.syncErr != nil {
		return nil, nil, syncCursor{}, f.syncErr
	}
	return []rawMessage{{Timestamp: time.Unix(1, 0).UTC(), ThreadID: "thread", ThreadName: "Ada", ThreadKind: "dm", SenderID: "ada", SenderName: "Ada", Text: "hello", MessageID: "message"}}, []conversationThread{{LastMessageAt: time.Unix(1, 0).UTC(), ThreadID: "thread", ThreadName: "Ada", ThreadKind: "dm"}}, syncCursor{Version: cursorVersion, Phase: cursorPhaseLive, AfterMicros: 1}, nil
}
func (f *fakeSession) FetchThreadMessages(_ context.Context, threadID, cursor string, limit int) ([]rawMessage, *conversationThread, string, bool, error) {
	f.lastThreadID = threadID
	f.lastCursor = cursor
	f.lastLimit = limit
	if f.threadErr != nil {
		return nil, nil, "", false, f.threadErr
	}
	thread := &conversationThread{LastMessageAt: time.Unix(2, 0).UTC(), ThreadID: threadID, ThreadName: "Ada", ThreadKind: "dm"}
	return []rawMessage{{Timestamp: time.Unix(1, 0).UTC(), ThreadID: threadID, ThreadName: "Ada", ThreadKind: "dm", SenderID: "ada", SenderName: "Ada", Text: "on-demand", MessageID: "m-thread"}}, thread, "next-cur", true, nil
}
func (f *fakeSession) Send(_ context.Context, threadID, text string, attachments []sendAttachment) (rawMessage, error) {
	f.lastSendAttachments = attachments
	var outAtts []attachment
	for _, a := range attachments {
		outAtts = append(outAtts, attachment{Type: "image", Name: a.Name, ContentType: a.ContentType, MediaID: "uploaded-1"})
	}
	return rawMessage{Timestamp: time.Unix(2, 0).UTC(), ThreadID: threadID, ThreadName: "Ada", ThreadKind: "dm", SenderName: "You", Text: text, MessageID: "sent", Attachments: outAtts, IsFromSelf: true}, nil
}
func (f *fakeSession) DownloadMedia(_ context.Context, mediaID string, key []byte) ([]byte, error) {
	f.lastMediaID = mediaID
	f.lastDecryptionKey = append([]byte(nil), key...)
	if f.mediaErr != nil {
		return nil, f.mediaErr
	}
	if len(f.mediaBytes) > 0 {
		return f.mediaBytes, nil
	}
	return []byte("png-bytes"), nil
}
func (*fakeSession) Close() {}

func TestHealthAndAuthentication(t *testing.T) {
	server := testServer(t)
	health := httptest.NewRecorder()
	server.handler().ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/health", nil))
	if health.Code != http.StatusOK {
		t.Fatalf("health status = %d", health.Code)
	}

	unauthorized := httptest.NewRecorder()
	server.handler().ServeHTTP(unauthorized, httptest.NewRequest(http.MethodPost, "/v1/sync", bytes.NewBufferString(`{}`)))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized status = %d", unauthorized.Code)
	}
}

func TestPairSyncAndSend(t *testing.T) {
	server := testServer(t)
	initial := callJSON(t, server, "/v1/connect", map[string]any{"credentials": map[string]string{"start": "1"}})
	if initial.Code != http.StatusOK {
		t.Fatalf("initial pairing status = %d, body = %s", initial.Code, initial.Body.String())
	}
	var challenge struct {
		Challenge struct {
			Kind   string            `json:"kind"`
			Prompt string            `json:"prompt"`
			State  map[string]string `json:"state"`
		} `json:"challenge"`
	}
	if err := json.Unmarshal(initial.Body.Bytes(), &challenge); err != nil {
		t.Fatal(err)
	}
	if challenge.Challenge.Kind != "qr" || challenge.Challenge.Prompt != "qr-payload" || challenge.Challenge.State["flowID"] == "" {
		t.Fatalf("challenge = %#v", challenge)
	}

	var paired *httptest.ResponseRecorder
	for range 20 {
		paired = callJSON(t, server, "/v1/connect", map[string]any{"credentials": map[string]string{"poll": "1", "flowID": challenge.Challenge.State["flowID"]}})
		var response map[string]any
		_ = json.Unmarshal(paired.Body.Bytes(), &response)
		if response["credentials"] != nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if paired == nil || paired.Code != http.StatusOK || !bytes.Contains(paired.Body.Bytes(), []byte("paired-session")) {
		t.Fatalf("paired response = %v", paired)
	}

	syncResponse := callJSON(t, server, "/v1/sync", map[string]any{"credentials": map[string]string{"session": "paired-session"}, "limit": 10})
	if syncResponse.Code != http.StatusOK || !bytes.Contains(syncResponse.Body.Bytes(), []byte(`"messageId":"message"`)) || !bytes.Contains(syncResponse.Body.Bytes(), []byte(`"threads":[`)) {
		t.Fatalf("sync status = %d, body = %s", syncResponse.Code, syncResponse.Body.String())
	}

	sendResponse := callJSON(t, server, "/v1/send", map[string]any{"credentials": map[string]string{"session": "paired-session"}, "threadId": "thread", "text": "on my way"})
	if sendResponse.Code != http.StatusOK || !bytes.Contains(sendResponse.Body.Bytes(), []byte(`"isFromSelf":true`)) {
		t.Fatalf("send status = %d, body = %s", sendResponse.Code, sendResponse.Body.String())
	}
}

func TestGoogleAccountCookiePairingRemainsAvailable(t *testing.T) {
	proto := &fakeProtocol{
		pair:    &fakePairing{challenge: pairingChallenge{Kind: "emoji", Prompt: "🐢"}},
		session: &fakeSession{},
	}
	server, err := newServer(testToken, proto, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	response := callJSON(t, server, "/v1/connect", map[string]any{
		"credentials": map[string]string{"cookies": `{"SAPISID":"secret"}`},
	})
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if proto.lastMethod != pairingMethodGoogle || proto.lastCookies["SAPISID"] != "secret" {
		t.Fatalf("method = %q, cookies = %#v", proto.lastMethod, proto.lastCookies)
	}
}

func TestConnectRejectsUnknownPairingMethod(t *testing.T) {
	server := testServer(t)
	response := callJSON(t, server, "/v1/connect", map[string]any{
		"credentials": map[string]string{"method": "oauth"},
	})
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
}

func TestConnectSurfacesSpecificPairingErrors(t *testing.T) {
	t.Run("start errors", func(t *testing.T) {
		cases := []struct {
			name string
			err  error
			want string
		}{
			{"no devices", fmt.Errorf("wrap: %w", libgm.ErrNoDevicesFound), "no Android phone running Google Messages"},
			{"phone inactive", fmt.Errorf("wrap: %w", libgm.ErrPhoneInactive), "has not been online recently"},
			{"generic", errors.New("boom"), "could not start pairing"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv, err := newServer(testToken, &fakeProtocol{startErr: tc.err}, zerolog.Nop())
				if err != nil {
					t.Fatal(err)
				}
				resp := callJSON(t, srv, "/v1/connect", map[string]any{
					"credentials": map[string]string{"cookies": `{"SAPISID":"secret"}`},
				})
				if resp.Code != http.StatusBadGateway || !strings.Contains(resp.Body.String(), tc.want) {
					t.Fatalf("status = %d, body = %s, want substring %q", resp.Code, resp.Body.String(), tc.want)
				}
			})
		}
	})

	t.Run("poll completion errors", func(t *testing.T) {
		cases := []struct {
			name string
			err  error
			want string
		}{
			{"wrong emoji", libgm.ErrIncorrectEmoji, "emoji selected on the Android phone did not match"},
			{"cancelled", fmt.Errorf("%w (denied)", libgm.ErrPairingCancelled), "cancelled on the Android phone"},
			{"timeout", fmt.Errorf("%w (code: 3/18)", libgm.ErrPairingTimeout), "timed out waiting for confirmation"},
			{"generic", errors.New("unknown"), "pairing was rejected or expired"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				proto := &fakeProtocol{
					pair: &fakePairing{
						challenge: pairingChallenge{Kind: "emoji", Prompt: "🐢"},
						waitErr:   tc.err,
					},
				}
				srv, err := newServer(testToken, proto, zerolog.Nop())
				if err != nil {
					t.Fatal(err)
				}
				initial := callJSON(t, srv, "/v1/connect", map[string]any{
					"credentials": map[string]string{"cookies": `{"SAPISID":"secret"}`},
				})
				if initial.Code != http.StatusOK {
					t.Fatalf("initial status = %d, body = %s", initial.Code, initial.Body.String())
				}
				var challenge struct {
					Challenge struct {
						State map[string]string `json:"state"`
					} `json:"challenge"`
				}
				if err := json.Unmarshal(initial.Body.Bytes(), &challenge); err != nil {
					t.Fatal(err)
				}
				var polled *httptest.ResponseRecorder
				for range 20 {
					polled = callJSON(t, srv, "/v1/connect", map[string]any{
						"credentials": map[string]string{"poll": "1", "flowID": challenge.Challenge.State["flowID"]},
					})
					if polled.Code != http.StatusOK {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				if polled == nil || polled.Code != http.StatusBadGateway || !strings.Contains(polled.Body.String(), tc.want) {
					t.Fatalf("polled = %v (%s), want 502 containing %q", polled.Code, polled.Body.String(), tc.want)
				}
			})
		}
	})
}

func TestThreadMessagesAndRateLimitHeaders(t *testing.T) {
	sess := &fakeSession{}
	srv, err := newServer(testToken, &fakeProtocol{pair: &fakePairing{}, session: sess}, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}

	resp := callJSON(t, srv, "/v1/thread-messages", map[string]any{
		"credentials": map[string]string{"session": "paired-session"},
		"threadId":    "conv-42",
		"limit":       25,
	})
	if resp.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.Code, resp.Body.String())
	}
	if sess.lastThreadID != "conv-42" || sess.lastLimit != 25 {
		t.Fatalf("got threadId=%q limit=%d", sess.lastThreadID, sess.lastLimit)
	}
	if !strings.Contains(resp.Body.String(), `"hasMore":true`) || !strings.Contains(resp.Body.String(), `"messageId":"m-thread"`) {
		t.Fatalf("unexpected body: %s", resp.Body.String())
	}

	// Unknown sync mode returns 400.
	badMode := callJSON(t, srv, "/v1/sync", map[string]any{
		"credentials": map[string]string{"session": "paired-session"},
		"mode":        "invalid-mode",
	})
	if badMode.Code != http.StatusBadRequest {
		t.Fatalf("bad mode status = %d, want 400", badMode.Code)
	}

	// Catalog sync mode passes through cleanly.
	catalogResp := callJSON(t, srv, "/v1/sync", map[string]any{
		"credentials": map[string]string{"session": "paired-session"},
		"mode":        "catalog",
	})
	if catalogResp.Code != http.StatusOK || sess.lastSyncMode != "catalog" {
		t.Fatalf("catalog status = %d, mode = %q", catalogResp.Code, sess.lastSyncMode)
	}

	// Rate limit error produces 429 with Retry-After header and retryAfterSeconds.
	sess.threadErr = &rateLimitError{RetryAfter: 90 * time.Second, Err: errors.New("429")}
	rlResp := callJSON(t, srv, "/v1/thread-messages", map[string]any{
		"credentials": map[string]string{"session": "paired-session"},
		"threadId":    "conv-42",
	})
	if rlResp.Code != http.StatusTooManyRequests {
		t.Fatalf("rate limit status = %d, want 429, body = %s", rlResp.Code, rlResp.Body.String())
	}
	if got := rlResp.Header().Get("Retry-After"); got != "90" {
		t.Fatalf("Retry-After = %q, want 90", got)
	}
	if !strings.Contains(rlResp.Body.String(), `"retryAfterSeconds":90`) {
		t.Fatalf("body = %s, want retryAfterSeconds:90", rlResp.Body.String())
	}
}

func TestMediaDownloadAndSendAttachments(t *testing.T) {
	sess := &fakeSession{mediaBytes: []byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a}}
	srv, err := newServer(testToken, &fakeProtocol{pair: &fakePairing{}, session: sess}, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}

	key := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	dl := callJSON(t, srv, "/v1/media/download", map[string]any{
		"credentials":   map[string]string{"session": "paired-session"},
		"mediaId":       "media-123",
		"decryptionKey": key,
		"contentType":   "image/png",
	})
	if dl.Code != http.StatusOK {
		t.Fatalf("media download status = %d, body = %s", dl.Code, dl.Body.String())
	}
	if dl.Header().Get("Content-Type") != "image/png" {
		t.Fatalf("Content-Type = %q, want image/png", dl.Header().Get("Content-Type"))
	}
	if !bytes.Equal(dl.Body.Bytes(), sess.mediaBytes) || sess.lastMediaID != "media-123" {
		t.Fatalf("unexpected downloaded media: len=%d mediaId=%q", dl.Body.Len(), sess.lastMediaID)
	}

	badKey := callJSON(t, srv, "/v1/media/download", map[string]any{
		"credentials":   map[string]string{"session": "paired-session"},
		"mediaId":       "media-123",
		"decryptionKey": "not-base64!!!",
	})
	if badKey.Code != http.StatusBadRequest {
		t.Fatalf("bad key status = %d, want 400", badKey.Code)
	}

	sendAtt := callJSON(t, srv, "/v1/send", map[string]any{
		"credentials": map[string]string{"session": "paired-session"},
		"threadId":    "thread-1",
		"text":        "",
		"attachments": []map[string]any{{
			"name":        "photo.png",
			"contentType": "image/png",
			"data":        base64.StdEncoding.EncodeToString([]byte("img")),
		}},
	})
	if sendAtt.Code != http.StatusOK || len(sess.lastSendAttachments) != 1 || sess.lastSendAttachments[0].Name != "photo.png" {
		t.Fatalf("send attachment status = %d, body = %s", sendAtt.Code, sendAtt.Body.String())
	}

	badAtt := callJSON(t, srv, "/v1/send", map[string]any{
		"credentials": map[string]string{"session": "valid-session"},
		"threadId":    "conv-1",
		"attachments": []map[string]any{{
			"name":        "broken.png",
			"contentType": "image/png",
			"data":        "!!!not-base64!!!",
		}},
	})
	if badAtt.Code != http.StatusBadRequest {
		t.Fatalf("malformed base64 attachment status = %d, want 400; body = %s", badAtt.Code, badAtt.Body.String())
	}
}

type livenessFakeSession struct {
	fakeSession
	dead   atomic.Bool
	closed atomic.Int32
}

func (f *livenessFakeSession) Alive() bool { return !f.dead.Load() }
func (f *livenessFakeSession) Close()      { f.closed.Add(1) }

type countingProtocol struct {
	mu       sync.Mutex
	opens    atomic.Int32
	gate     chan struct{}
	sessions []*livenessFakeSession
}

func (p *countingProtocol) StartPairing(context.Context, pairingMethod, map[string]string) (pairing, error) {
	return &fakePairing{}, nil
}

func (p *countingProtocol) OpenSession(ctx context.Context, _ string) (bridgeSession, error) {
	p.opens.Add(1)
	if p.gate != nil {
		select {
		case <-p.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	sess := &livenessFakeSession{}
	p.mu.Lock()
	p.sessions = append(p.sessions, sess)
	p.mu.Unlock()
	return sess, nil
}

func TestGetSessionCoalescesConcurrentOpensAndEvictsDeadSessions(t *testing.T) {
	proto := &countingProtocol{gate: make(chan struct{})}
	srv, err := newServer(testToken, proto, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	// 4 concurrent callers for the same uncached session must share ONE OpenSession.
	const callers = 4
	results := make([]bridgeSession, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := range callers {
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = srv.getSession(context.Background(), "same-opaque")
		}(i)
	}
	time.Sleep(25 * time.Millisecond)
	close(proto.gate)
	wg.Wait()

	if got := proto.opens.Load(); got != 1 {
		t.Fatalf("OpenSession calls = %d, want 1", got)
	}
	for i := range callers {
		if errs[i] != nil || results[i] != results[0] {
			t.Fatalf("caller %d got (%v, %v), want shared session", i, results[i], errs[i])
		}
	}

	// Marking the cached session dead must evict, close, and reopen on next call.
	first := results[0].(*livenessFakeSession)
	first.dead.Store(true)
	proto.gate = nil

	reopened, err := srv.getSession(context.Background(), "same-opaque")
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	if reopened == first {
		t.Fatal("expected a newly opened session after marking previous session dead")
	}
	if first.closed.Load() != 1 {
		t.Fatalf("dead session closed count = %d, want 1", first.closed.Load())
	}
	if got := proto.opens.Load(); got != 2 {
		t.Fatalf("OpenSession calls after evict = %d, want 2", got)
	}
}

func TestGetSessionCancelsOpenAndWakesWaitersOnClose(t *testing.T) {
	proto := &countingProtocol{gate: make(chan struct{})}
	srv, err := newServer(testToken, proto, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}

	leaderDone := make(chan error, 1)
	go func() {
		_, err := srv.getSession(context.Background(), "shutdown-opaque")
		leaderDone <- err
	}()

	// Wait until leader has entered OpenSession so the second caller joins as a waiter.
	deadline := time.Now().Add(time.Second)
	for proto.opens.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if proto.opens.Load() != 1 {
		t.Fatalf("expected leader to start OpenSession")
	}

	waiterDone := make(chan error, 1)
	go func() {
		_, err := srv.getSession(context.Background(), "shutdown-opaque")
		waiterDone <- err
	}()
	time.Sleep(15 * time.Millisecond)

	srv.Close()

	select {
	case err := <-waiterDone:
		if err == nil {
			t.Fatal("expected waiter error on server close")
		}
	case <-time.After(time.Second):
		t.Fatal("waiter blocked past server close")
	}
	select {
	case err := <-leaderDone:
		if err == nil {
			t.Fatal("expected leader error on server close")
		}
	case <-time.After(time.Second):
		t.Fatal("leader OpenSession was not canceled on server close")
	}
}

type panickingProtocol struct {
	countingProtocol
	panicOnce atomic.Bool
}

func (p *panickingProtocol) OpenSession(ctx context.Context, opaque string) (bridgeSession, error) {
	if p.panicOnce.CompareAndSwap(true, false) {
		panic("boom during OpenSession")
	}
	return p.countingProtocol.OpenSession(ctx, opaque)
}

func TestGetSessionRecoversOpenSessionPanicWithoutWedgingKey(t *testing.T) {
	proto := &panickingProtocol{}
	proto.panicOnce.Store(true)
	srv, err := newServer(testToken, proto, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	if _, err := srv.getSession(context.Background(), "panic-opaque"); err == nil {
		t.Fatal("expected error from panicking OpenSession")
	}
	// A subsequent call for the same key must succeed promptly (not wedge on a stuck opening entry).
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	sess, err := srv.getSession(ctx, "panic-opaque")
	if err != nil || sess == nil {
		t.Fatalf("subsequent getSession after panic = (%v, %v), want live session", sess, err)
	}
}

func TestConversationThreadAlwaysSerializesArchivedField(t *testing.T) {
	raw, err := json.Marshal(conversationThread{
		LastMessageAt: time.Unix(10, 0).UTC(),
		ThreadID:      "conv-1",
		ThreadName:    "Active",
		ThreadKind:    "dm",
		Archived:      false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"archived":false`) {
		t.Fatalf("expected explicit archived:false in JSON, got %s", raw)
	}
}

func testServer(t *testing.T) *server {
	t.Helper()
	result, err := newServer(testToken, &fakeProtocol{pair: &fakePairing{}, session: &fakeSession{}}, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func callJSON(t *testing.T, server *server, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
	request.Header.Set("Authorization", "Bearer "+testToken)
	response := httptest.NewRecorder()
	server.handler().ServeHTTP(response, request)
	return response
}
