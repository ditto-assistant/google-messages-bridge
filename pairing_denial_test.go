package main

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

func TestGooglePairingDenial(t *testing.T) {
	const challenge = `[7,"private", [["type.googleapis.com/google.internal.communications.instantmessaging.v1.TachyonError",[49]]]]`
	for _, tc := range []struct{ body, want string }{
		{challenge, securityCheck},
		{strings.Replace(challenge, "[49]", "[1]", 1), lookupDenied},
		{strings.Replace(challenge, "TachyonError", "Other", 1), lookupDenied},
		{strings.Replace(challenge, "[7,", "[5,", 1), lookupDenied},
		{"private [49]", lookupDenied},
		{"[]", lookupDenied},
	} {
		req, err := http.NewRequest(http.MethodPost, util.SignInGaiaURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp := &http.Response{StatusCode: 403, Request: req}
		failure := events.RequestError{Data: &gmproto.ErrorResponse{Type: 7, Message: "private"}, HTTP: &events.HTTPError{Resp: resp, Body: []byte(tc.body)}}
		var logs bytes.Buffer
		srv, err := newServer(testToken, &fakeProtocol{startErr: fmt.Errorf("lookup: %w", failure)}, zerolog.New(&logs))
		if err != nil {
			t.Fatal(err)
		}
		result := callJSON(t, srv, "/v1/connect", map[string]any{"credentials": map[string]string{"cookies": `{"SID":"private"}`}})
		if result.Code != 502 || !strings.Contains(result.Body.String(), tc.want) || !strings.Contains(logs.String(), tc.want) ||
			strings.Contains(result.Body.String()+logs.String(), "private") {
			t.Fatal("wrong or unsafe pairing result")
		}
		resp.StatusCode = 401
		if pairingDenial(failure) != "" {
			t.Fatal("misclassified 401")
		}
		resp.StatusCode = 403
		req.URL.Path = "/web/config"
		if pairingDenial(failure) != "" {
			t.Fatal("misclassified config")
		}
	}
}

func TestTypedVerificationDenialWithoutBody(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, util.SignInGaiaURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	failure := events.ErrAttestationRequired
	failure.HTTP = &events.HTTPError{Resp: &http.Response{StatusCode: http.StatusForbidden, Request: req}}
	if got := pairingDenial(fmt.Errorf("lookup: %w", failure)); got != securityCheck {
		t.Fatalf("typed verification denial = %q", got)
	}
	req.URL.Path = "/web/config"
	if got := pairingDenial(failure); got != "" {
		t.Fatalf("misclassified config denial = %q", got)
	}
}

func TestLibGMLoggerExcludesResponseBodyLevels(t *testing.T) {
	for _, level := range []zerolog.Level{zerolog.TraceLevel, zerolog.DebugLevel, zerolog.InfoLevel, zerolog.WarnLevel, zerolog.Disabled} {
		parent := zerolog.New(&bytes.Buffer{}).Level(level)
		if got := newLibGMProtocol(parent).logger.GetLevel(); got != max(level, zerolog.InfoLevel) || parent.GetLevel() != level {
			t.Fatalf("parent %v became %v, libgm %v", level, parent.GetLevel(), got)
		}
	}
}

func TestUnexpectedPairingFailureRedactsProviderDetail(t *testing.T) {
	var logs bytes.Buffer
	srv, err := newServer(testToken, &fakeProtocol{startErr: fmt.Errorf("private provider detail")}, zerolog.New(&logs))
	if err != nil {
		t.Fatal(err)
	}
	result := callJSON(t, srv, "/v1/connect", map[string]any{"credentials": map[string]string{"cookies": `{"SID":"private"}`}})
	if result.Code != http.StatusBadGateway || !strings.Contains(logs.String(), "failed to start Google Messages pairing") || strings.Contains(result.Body.String()+logs.String(), "private") {
		t.Fatal("unsafe or missing pairing failure diagnostic")
	}
}
