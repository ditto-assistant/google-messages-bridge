package main

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

// rotatedCookieResponse builds a synthetic Google response whose Set-Cookie
// headers exercise the same AuthData.UpdateCookiesFromResponse code path the
// real client runs after every request.
func rotatedCookieResponse(cookies ...string) *http.Response {
	header := http.Header{}
	for _, cookie := range cookies {
		header.Add("Set-Cookie", cookie)
	}
	return &http.Response{Header: header}
}

func refreshTestAuth(cookies map[string]string) *libgm.AuthData {
	auth := libgm.NewAuthData()
	auth.Browser = &gmproto.Device{SourceID: "desktop"}
	auth.Mobile = &gmproto.Device{SourceID: "Pixel"}
	auth.TachyonAuthToken = []byte("token")
	if cookies != nil {
		auth.SetCookies(cookies)
	}
	return auth
}

func refreshTestSession(auth *libgm.AuthData) *libGMSession {
	return &libGMSession{
		client:          &fakeGMSyncClient{},
		logger:          zerolog.Nop(),
		auth:            auth,
		baselineCookies: snapshotCookies(auth.Cookies),
	}
}

func decodeSessionBlob(t *testing.T, blob string) map[string]any {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(blob)
	if err != nil {
		t.Fatalf("refreshed session is not base64: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("refreshed session is not JSON: %v", err)
	}
	return parsed
}

func TestRefreshedSessionSurfacesRotatedCookies(t *testing.T) {
	auth := refreshTestAuth(map[string]string{
		"SID":              "old-sid",
		"OSID":             "old-osid",
		"__Secure-1PSIDTS": "old-psidts",
	})
	sess := refreshTestSession(auth)

	// Google rotates __Secure-1PSIDTS on a response; libgm applies it to the
	// live auth data in place.
	auth.UpdateCookiesFromResponse(rotatedCookieResponse("__Secure-1PSIDTS=new-psidts; Domain=.google.com; Path=/; Secure; HttpOnly"))

	blob, changed := sess.RefreshedSession()
	if !changed {
		t.Fatalf("RefreshedSession did not report a change after cookie rotation")
	}
	parsed := decodeSessionBlob(t, blob)
	cookies, _ := parsed["cookies"].(map[string]any)
	if cookies["__Secure-1PSIDTS"] != "new-psidts" {
		t.Fatalf("refreshed session cookies = %#v, want rotated __Secure-1PSIDTS", cookies)
	}
	if cookies["SID"] != "old-sid" || cookies["OSID"] != "old-osid" {
		t.Fatalf("refreshed session cookies = %#v, want untouched SID/OSID", cookies)
	}
	if parsed["browser"] == nil || parsed["mobile"] == nil {
		t.Fatalf("refreshed session lost browser/mobile pairing data: %#v", parsed)
	}
}

func TestRefreshedSessionUnchangedReportsNothing(t *testing.T) {
	auth := refreshTestAuth(map[string]string{"SID": "sid", "OSID": "osid"})
	sess := refreshTestSession(auth)

	if blob, changed := sess.RefreshedSession(); changed || blob != "" {
		t.Fatalf("RefreshedSession = (%q, %v) without any rotation, want (\"\", false)", blob, changed)
	}
}

func TestRefreshedSessionSuppressesRequiredCookieRemoval(t *testing.T) {
	auth := refreshTestAuth(map[string]string{
		"SID":     "sid",
		"OSID":    "osid",
		"SAPISID": "sapisid",
	})
	sess := refreshTestSession(auth)

	// Simulate the post-#219 library behavior of deleting an expired required
	// cookie: upstream suppresses the save in that case, so the bridge must
	// not surface a session that lost a required cookie either.
	auth.CookiesLock.Lock()
	delete(auth.Cookies, "OSID")
	auth.CookiesLock.Unlock()

	if blob, changed := sess.RefreshedSession(); changed || blob != "" {
		t.Fatalf("RefreshedSession = (%q, %v) after required cookie removal, want suppression", blob, changed)
	}
}

func TestRefreshedSessionSurfacesNonRequiredCookieRemoval(t *testing.T) {
	auth := refreshTestAuth(map[string]string{
		"SID":  "sid",
		"OSID": "osid",
		"NID":  "tracking",
	})
	sess := refreshTestSession(auth)

	auth.CookiesLock.Lock()
	delete(auth.Cookies, "NID")
	auth.CookiesLock.Unlock()

	blob, changed := sess.RefreshedSession()
	if !changed {
		t.Fatalf("RefreshedSession did not report removal of a non-required cookie")
	}
	cookies := decodeSessionBlob(t, blob)["cookies"].(map[string]any)
	if _, ok := cookies["NID"]; ok {
		t.Fatalf("refreshed session still contains removed cookie: %#v", cookies)
	}
	if cookies["SID"] != "sid" || cookies["OSID"] != "osid" {
		t.Fatalf("refreshed session cookies = %#v, want required cookies untouched", cookies)
	}
}

func TestRefreshedSessionPhonePairedSessionHasNoCookies(t *testing.T) {
	// QR-paired sessions have no Google cookie jar; nothing can rotate.
	sess := refreshTestSession(refreshTestAuth(nil))

	if blob, changed := sess.RefreshedSession(); changed || blob != "" {
		t.Fatalf("RefreshedSession = (%q, %v) for a phone-paired session, want (\"\", false)", blob, changed)
	}
}

func TestRefreshedSessionBlobCanBeReopened(t *testing.T) {
	auth := refreshTestAuth(map[string]string{"SID": "old", "__Secure-1PSIDTS": "old-psidts"})
	sess := refreshTestSession(auth)
	auth.UpdateCookiesFromResponse(rotatedCookieResponse("__Secure-1PSIDTS=new-psidts; Domain=.google.com; Path=/; Secure; HttpOnly"))

	blob, changed := sess.RefreshedSession()
	if !changed {
		t.Fatalf("RefreshedSession did not report a change after cookie rotation")
	}

	// The surfaced blob must pass the same validation OpenSession applies to
	// caller-presented sessions, so the caller can adopt it directly.
	raw, err := base64.RawURLEncoding.DecodeString(blob)
	if err != nil {
		t.Fatalf("refreshed session is not base64: %v", err)
	}
	reparsed := libgm.NewAuthData()
	if err := json.Unmarshal(raw, reparsed); err != nil {
		t.Fatalf("refreshed session does not parse as auth data: %v", err)
	}
	if reparsed.Browser == nil || reparsed.Mobile == nil || len(reparsed.TachyonAuthToken) == 0 {
		t.Fatalf("refreshed session is incomplete: browser=%v mobile=%v token=%d bytes",
			reparsed.Browser, reparsed.Mobile, len(reparsed.TachyonAuthToken))
	}
	if reparsed.Cookies["__Secure-1PSIDTS"] != "new-psidts" {
		t.Fatalf("reopened cookies = %#v, want rotated __Secure-1PSIDTS", reparsed.Cookies)
	}

	// A session opened from the refreshed blob must not immediately surface it
	// again: the rotated cookies are its baseline.
	adopted := &libGMSession{
		client:          &fakeGMSyncClient{},
		logger:          zerolog.Nop(),
		auth:            reparsed,
		baselineCookies: snapshotCookies(reparsed.Cookies),
	}
	if blob2, changed2 := adopted.RefreshedSession(); changed2 || blob2 != "" {
		t.Fatalf("adopted session immediately re-surfaced (%q, %v), want (\"\", false)", blob2, changed2)
	}
}

func TestRefreshedSessionTracksConcurrentRotation(t *testing.T) {
	auth := refreshTestAuth(map[string]string{"SID": "sid", "__Secure-1PSIDTS": "old-psidts"})
	sess := refreshTestSession(auth)

	// Regression guard for the read-lock discipline: rotate cookies the way
	// libgm does after every response while RefreshedSession runs concurrently.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			auth.UpdateCookiesFromResponse(rotatedCookieResponse("__Secure-1PSIDTS=rotated-" + strconv.Itoa(i) + "; Path=/"))
		}
	}()
	defer func() {
		close(stop)
		wg.Wait()
	}()

	deadline := time.Now().Add(2 * time.Second)
	surfaced := false
	for time.Now().Before(deadline) && !surfaced {
		blob, changed := sess.RefreshedSession()
		if changed {
			if blob == "" {
				t.Fatalf("RefreshedSession reported a change without a blob")
			}
			surfaced = true
		}
	}
	if !surfaced {
		t.Fatalf("RefreshedSession never surfaced the concurrently rotated cookies")
	}
}

func TestServerAttachesRefreshedSessionToJSONResponses(t *testing.T) {
	proto := &fakeProtocol{
		pair: &fakePairing{},
		session: &refreshFakeSession{
			fakeSession: fakeSession{},
			refreshed:   " refreshed-session-blob ",
		},
	}
	server, err := newServer(testToken, proto, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}

	syncResponse := callJSON(t, server, "/v1/sync", map[string]any{
		"credentials": map[string]string{"session": "paired-session"},
	})
	if syncResponse.Code != http.StatusOK {
		t.Fatalf("sync status = %d, body = %s", syncResponse.Code, syncResponse.Body.String())
	}
	var syncBody map[string]any
	if err := json.Unmarshal(syncResponse.Body.Bytes(), &syncBody); err != nil {
		t.Fatal(err)
	}
	if got := syncBody["refreshedSession"]; got != " refreshed-session-blob " {
		t.Fatalf("sync refreshedSession = %#v, want the surfaced blob", got)
	}

	sendResponse := callJSON(t, server, "/v1/send", map[string]any{
		"credentials": map[string]string{"session": "paired-session"},
		"threadId":    "thread",
		"text":        "hello",
	})
	if sendResponse.Code != http.StatusOK {
		t.Fatalf("send status = %d, body = %s", sendResponse.Code, sendResponse.Body.String())
	}
	var sendBody map[string]any
	if err := json.Unmarshal(sendResponse.Body.Bytes(), &sendBody); err != nil {
		t.Fatal(err)
	}
	if got := sendBody["refreshedSession"]; got != " refreshed-session-blob " {
		t.Fatalf("send refreshedSession = %#v, want the surfaced blob", got)
	}

	threadResponse := callJSON(t, server, "/v1/thread-messages", map[string]any{
		"credentials": map[string]string{"session": "paired-session"},
		"threadId":    "thread",
	})
	if threadResponse.Code != http.StatusOK {
		t.Fatalf("thread-messages status = %d, body = %s", threadResponse.Code, threadResponse.Body.String())
	}
	var threadBody map[string]any
	if err := json.Unmarshal(threadResponse.Body.Bytes(), &threadBody); err != nil {
		t.Fatal(err)
	}
	if got := threadBody["refreshedSession"]; got != " refreshed-session-blob " {
		t.Fatalf("thread-messages refreshedSession = %#v, want the surfaced blob", got)
	}
}

func TestServerOmitsRefreshedSessionWhenUnchanged(t *testing.T) {
	server := testServer(t)

	response := callJSON(t, server, "/v1/sync", map[string]any{
		"credentials": map[string]string{"session": "paired-session"},
	})
	if response.Code != http.StatusOK {
		t.Fatalf("sync status = %d, body = %s", response.Code, response.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if _, ok := body["refreshedSession"]; ok {
		t.Fatalf("sync response contains refreshedSession without rotation: %s", response.Body.String())
	}
}

// refreshFakeSession extends the shared server-test fake with the optional
// sessionRefresher capability.
type refreshFakeSession struct {
	fakeSession
	refreshed string
}

func (f *refreshFakeSession) RefreshedSession() (string, bool) {
	if f.refreshed == "" {
		return "", false
	}
	return f.refreshed, true
}
