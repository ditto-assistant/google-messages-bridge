package main

import (
	"encoding/base64"
	"encoding/json"
	"maps"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
)

// requiredGoogleCookies mirrors the required-cookie list that upstream
// mautrix/gmessages exports as libgm.RequiredCookies in PR #219
// (922bf22b65f4ae0cd25e958c69fba9c7cfbbba57, "libgm,handlegmessages: save
// cookies when Google changes them"). The pinned v0.2612.0 release does not
// export that symbol yet, so the list is reproduced here as a compatibility
// shim; replace it with the library variable once a release containing #219
// is available. See compat_gmessages_test.go for the pinned library behavior.
var requiredGoogleCookies = []string{"SID", "HSID", "OSID", "SSID", "APISID", "SAPISID"}

// snapshotCookies clones a cookie map so it can be compared later without
// holding the library's CookiesLock. A nil map stays nil.
func snapshotCookies(cookies map[string]string) map[string]string {
	if cookies == nil {
		return nil
	}
	return maps.Clone(cookies)
}

// snapshotLockedCookies clones the live cookie jar while holding the library's
// read lock so the map is not mutated mid-copy by an in-flight response.
func snapshotLockedCookies(auth *libgm.AuthData) map[string]string {
	auth.CookiesLock.RLock()
	defer auth.CookiesLock.RUnlock()
	return snapshotCookies(auth.Cookies)
}

// RefreshedSession reports an updated opaque session string when Google has
// rotated the session's cookies since the session was opened.
//
// libgm applies Set-Cookie updates from every Google response to the live
// AuthData, but as of the pinned v0.2612.0 release nothing persists the
// rotated values. This bridge holds no state of its own and the caller's
// stored session blob is the only durable copy, so a bridge restart or a
// 30-minute idle eviction resumes from the stale cookies captured at pairing
// time and can eventually lose the pairing. This is the bridge-side
// equivalent of mautrix/gmessages PR #219, where the connector listens for
// libgm's events.CookiesUpdated and saves the rotated session to the store.
//
// The pinned release does not publish that event, the CookieUpdate result of
// AuthData.UpdateCookiesFromResponse, or the RequiredCookies list, so the
// session instead compares the live cookie jar against the snapshot taken
// when the session was opened and re-serializes the auth data on demand. The
// missing public API is documented in compat_gmessages_test.go; a release
// containing #219 lets this be replaced with an event subscription that also
// covers failure responses.
//
// Mirroring PR #219's suppression rules, a change is not surfaced when a
// required Google cookie disappeared: upstream skips saving in that case
// because the client is likely transitioning into a failed auth state rather
// than a healthy rotation. Upstream also skips responses that followed
// redirects; that signal is internal to the library and cannot be reproduced
// here, which is an accepted limitation of the bridge-side port.
func (s *libGMSession) RefreshedSession() (string, bool) {
	if s.auth == nil || s.auth.Cookies == nil {
		// Phone-paired (QR) sessions carry no Google cookies, and a client
		// with a nil cookie jar never records rotated cookies either.
		return "", false
	}
	current := snapshotLockedCookies(s.auth)
	if maps.Equal(current, s.baselineCookies) {
		return "", false
	}
	for _, name := range requiredGoogleCookies {
		if _, wasPresent := s.baselineCookies[name]; wasPresent {
			if _, stillPresent := current[name]; !stillPresent {
				s.logger.Debug().
					Str("cookie", name).
					Msg("Not refreshing session after a required Google cookie was removed")
				return "", false
			}
		}
	}
	raw, err := json.Marshal(s.auth)
	if err != nil {
		s.logger.Warn().Err(err).Msg("Failed to serialize rotated Google cookies")
		return "", false
	}
	return base64.RawURLEncoding.EncodeToString(raw), true
}
