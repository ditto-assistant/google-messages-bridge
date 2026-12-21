package main

// Compatibility fixture for mautrix/gmessages PR #219
// ("libgm,handlegmessages: save cookies when Google changes them", head
// 922bf22b65f4ae0cd25e958c69fba9c7cfbbba57) against the pinned
// go.mau.fi/mautrix-gmessages v0.2612.0 release.
//
// PR #219 contains changes that only make sense inside the library and cannot
// be reimplemented by the bridge without vendoring code:
//
//   - events.CookiesUpdated: a new event fired after responses change the
//     cookie jar. Not present in v0.2612.0 (events/ready.go declares only
//     ClientReady, AuthTokenRefreshed, GaiaLoggedOut, NoDataReceived,
//     AccountChange, RequestError, HTTPError, ListenFatalError,
//     ListenTemporaryError, ListenRecovered, PhoneNotResponding,
//     PhoneRespondingAgain, PingFailed, HackySetActiveMayFail).
//   - AuthData.UpdateCookiesFromResponse returning a CookieUpdate
//     {Changed, RemovedRequired}: v0.2612.0 returns nothing.
//   - Expiry-aware updates: #219 deletes cookies whose Max-Age is negative or
//     whose Expires has passed and tracks required-cookie removal; v0.2612.0
//     blindly overwrites, so an expired cookie's literal value stays in the
//     jar and keeps being sent (the fixture below pins this observed
//     behavior).
//   - Client.updateCookies suppressing the event when a required cookie was
//     removed or the response followed a redirect: unexported library
//     internals; the bridge has no access to raw responses.
//   - libgm.RequiredCookies: the exported required-cookie list. The bridge
//     mirrors it in requiredGoogleCookies (session_refresh.go) until a
//     release exposes it.
//
// The tests below pin the observable v0.2612.0 behavior the bridge's
// cookie-rotation refresh relies on. When the dependency is upgraded to a
// release containing #219, the expired-cookie assertions here will fail —
// that is the signal to switch session_refresh.go to the event-driven API and
// drop the compatibility shims.

import (
	"net/http"
	"testing"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
)

func compatAuth(cookies map[string]string) *libgm.AuthData {
	auth := libgm.NewAuthData()
	if cookies != nil {
		auth.SetCookies(cookies)
	}
	return auth
}

func TestCompatPinnedReleaseOverwritesChangedCookies(t *testing.T) {
	auth := compatAuth(map[string]string{"__Secure-1PSIDTS": "old"})
	auth.UpdateCookiesFromResponse(&http.Response{Header: http.Header{
		"Set-Cookie": []string{"__Secure-1PSIDTS=rotated; Domain=.google.com; Path=/; Secure; HttpOnly"},
	}})
	if auth.Cookies["__Secure-1PSIDTS"] != "rotated" {
		t.Fatalf("pinned release did not apply a rotated cookie: %#v", auth.Cookies)
	}
}

func TestCompatPinnedReleaseKeepsExpiredCookies(t *testing.T) {
	// PR #219 deletes cookies announced with Max-Age < 0 or an expired Expires
	// value. The pinned release instead stores the cookie's literal value.
	auth := compatAuth(map[string]string{"__Secure-1PSIDTS": "old"})
	auth.UpdateCookiesFromResponse(&http.Response{Header: http.Header{
		"Set-Cookie": []string{"__Secure-1PSIDTS=; Path=/; Max-Age=0"},
	}})
	value, present := auth.Cookies["__Secure-1PSIDTS"]
	if !present {
		t.Fatal("pinned release removed an expired cookie; PR #219 behavior has shipped — revisit session_refresh.go and this fixture")
	}
	if value != "" {
		t.Fatalf("pinned release stored %q for a cleared cookie, want an empty literal", value)
	}
}

func TestCompatPinnedReleaseNeverDeletesCookies(t *testing.T) {
	auth := compatAuth(map[string]string{"SID": "sid"})
	auth.UpdateCookiesFromResponse(&http.Response{Header: http.Header{
		"Set-Cookie": []string{"SID=; Path=/; Max-Age=-1"},
	}})
	if _, present := auth.Cookies["SID"]; !present {
		t.Fatal("pinned release deleted a cookie; PR #219 behavior has shipped — revisit session_refresh.go and this fixture")
	}
}

func TestCompatPinnedReleaseCookieJarSnapshotContract(t *testing.T) {
	// The bridge's rotation detection reads Cookies under the exported
	// CookiesLock and re-serializes via MarshalJSON; pin that both stay
	// exported and behave as the refresh logic expects.
	auth := compatAuth(map[string]string{"SID": "sid", "OSID": "osid"})
	auth.CookiesLock.RLock()
	cloned := snapshotCookies(auth.Cookies)
	auth.CookiesLock.RUnlock()
	if len(cloned) != 2 || cloned["SID"] != "sid" || cloned["OSID"] != "osid" {
		t.Fatalf("cookie snapshot = %#v, want a faithful copy", cloned)
	}

	if !auth.HasCookies() {
		t.Fatal("HasCookies = false for a Google session with cookies")
	}
	var phonePaired libgm.AuthData
	if !phonePaired.HasCookies() {
		t.Fatal("HasCookies = false for a phone-paired session without a Google account")
	}
}
