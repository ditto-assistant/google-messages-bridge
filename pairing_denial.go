package main

import (
	"encoding/json"
	"errors"
	"net/http"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

const (
	securityCheck = "Google Messages requires additional verification"
	lookupDenied  = "Google Messages denied device lookup"
)

// Scope the diagnosis to SignInGaia. Configuration, token refresh and
// phone confirmation errors have different recovery paths.
func pairingDenial(err error) string {
	var failure events.HTTPError
	if !errors.As(err, &failure) || failure.Resp == nil || failure.Resp.StatusCode != http.StatusForbidden {
		return ""
	}
	req := failure.Resp.Request
	if req == nil || req.URL == nil || req.URL.String() != util.SignInGaiaURL {
		return ""
	}
	if requiresVerification(failure.Body) {
		return securityCheck
	}
	return lookupDenied
}

// The pinned libgm drops ErrorClass field 2. Follow mautrix/gmessages#195
// until the next stable release exposes ErrAttestationRequired. Never infer
// this from the permission message shared with other 403s.
func requiresVerification(body []byte) bool {
	const tachyon = "type.googleapis.com/google.internal.communications.instantmessaging.v1.TachyonError"
	var fields []json.RawMessage
	var details [][]json.RawMessage
	var kind int
	if len(body) > 64<<10 || json.Unmarshal(body, &fields) != nil || len(fields) < 3 ||
		json.Unmarshal(fields[0], &kind) != nil || kind != 7 || json.Unmarshal(fields[2], &details) != nil {
		return false
	}
	for _, detail := range details {
		var name string
		var codes []int
		if len(detail) >= 2 && json.Unmarshal(detail[0], &name) == nil && name == tachyon &&
			json.Unmarshal(detail[1], &codes) == nil && len(codes) > 0 && codes[0] == 49 {
			return true
		}
	}
	return false
}
