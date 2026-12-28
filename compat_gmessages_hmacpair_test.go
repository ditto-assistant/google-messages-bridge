package main

// Compatibility fixture for mautrix/gmessages#228
// (https://github.com/mautrix/gmessages/pull/228, head bf03477ddb1182b584c91a621388d74aa0fb9388,
// "libgm: ignore pre-pairing HMAC mismatches in hmacFailureLimit").
//
// Classification: library-only change. The entire upstream fix lives inside
// unexported pkg/libgm internals (Client.isPrePairingMessage, Client.hmacFailures,
// hmacFailureLimit) that gate the fatal ErrPairingKeysRejected event emitted from
// Client.HandleRPCMsg. Message decryption is not observable or hookable from the
// bridge, the upstream connector was not changed, and vendoring is not allowed,
// so the pinned v0.2612.0 dependency keeps the unfixed behavior until a release
// containing #228 is adopted.
//
// Missing public API (documented here because none exists upstream to call):
//   - no exported way to suppress or reclassify pre-pairing HMAC failures;
//   - no exported counterpart of the unexported isPrePairingMessage helper
//     (message StartExecute timestamp strictly before AuthData.DestPairedAt);
//   - no exported constant or hook for the fatal HMAC failure limit.
//
// These fixtures therefore pin the observed v0.2612.0 behavior as synthetic
// regression tests driven purely through the exported Client API:
//   - the fatal limit fires after 20 consecutive matching-source HMAC failures;
//   - the streak resets after one successful decryption (consecutive accounting);
//   - messages from other devices never count toward the limit;
//   - the pre-pairing window (TestCompat...PrePairing...) is NOT exempted in
//     v0.2612.0 — this is exactly the false positive that #228 fixes upstream.
//     That assertion intentionally fails once a release containing #228 is
//     adopted; when it breaks, rewrite it to expect suppression and consider
//     surfacing the exemption to callers.
//
// Bridge-side connection contract (TestCompat...SessionOpenFailsOnKeysRejected):
// a fresh session whose listener fires ErrPairingKeysRejected fails OpenSession
// with a classifiable error; with #228 semantics that death becomes rarer for
// pre-pairing noise, but the plumbing must keep working either way.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/crypto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
	"go.mau.fi/util/exhttp"
	"google.golang.org/protobuf/proto"
)

// compatHMACFailureLimit mirrors the unexported hmacFailureLimit in
// mautrix-gmessages v0.2612.0 (20 consecutive failures). If the library ever
// changes the limit, these fixtures fail and must be re-derived from the new
// release notes.
const compatHMACFailureLimit = 20

const (
	compatBrowserSourceID = "compat-browser-source"
	compatMobileSourceID  = "compat-mobile-source"
)

// compatPairingClient builds a real libgm.Client with no network access.
// HandleRPCMsg only needs AuthData device identity and RequestCrypto keys; ack
// queueing is in-memory, so nothing dials Google Messages.
func compatPairingClient(t *testing.T) (*libgm.Client, *libgm.AuthData, chan any) {
	t.Helper()
	auth := libgm.NewAuthData()
	auth.Browser = &gmproto.Device{SourceID: compatBrowserSourceID}
	auth.Mobile = &gmproto.Device{SourceID: compatMobileSourceID}
	auth.TachyonAuthToken = []byte("compat-fixture-token")
	events := make(chan any, compatHMACFailureLimit+1)
	client := libgm.NewClient(auth, nil, zerolog.Nop(), exhttp.SensibleClientSettings)
	client.SetEventHandler(func(evt any) {
		select {
		case events <- evt:
		default:
		}
	})
	return client, auth, events
}

// compatUndecryptableMessage returns a DataEvent whose EncryptedData never
// decrypts under the client's RequestCrypto keys: the 48-byte payload guarantees
// the length precheck passes and the deterministic trailing bytes guarantee an
// HMAC mismatch, the exact condition counted toward the fatal limit.
func compatUndecryptableMessage(auth *libgm.AuthData, startExecute uint64, seq int) *gmproto.IncomingRPCMessage {
	badPayload := make([]byte, 48)
	for i := range badPayload {
		badPayload[i] = byte(i + 1)
	}
	payload, err := proto.Marshal(&gmproto.RPCMessageData{EncryptedData: badPayload})
	if err != nil {
		panic(fmt.Sprintf("compat fixture: marshal RPCMessageData: %v", err))
	}
	return &gmproto.IncomingRPCMessage{
		ResponseID:   fmt.Sprintf("compat-hmac-%d", seq),
		BugleRoute:   gmproto.BugleRoute_DataEvent,
		StartExecute: startExecute,
		Mobile:       &gmproto.Device{SourceID: auth.Mobile.SourceID},
		Browser:      &gmproto.Device{SourceID: auth.Browser.SourceID},
		MessageData:  payload,
	}
}

func compatForeignMessage(auth *libgm.AuthData, seq int) *gmproto.IncomingRPCMessage {
	msg := compatUndecryptableMessage(auth, 0, seq)
	// Different source IDs on both sides: the fatal counter ignores these.
	msg.Mobile = &gmproto.Device{SourceID: "some-other-phone"}
	msg.Browser = &gmproto.Device{SourceID: "some-other-browser"}
	return msg
}

func compatDrainEvents(events chan any) []any {
	var got []any
	for {
		select {
		case evt := <-events:
			got = append(got, evt)
		default:
			return got
		}
	}
}

func compatAssertKeysRejected(t *testing.T, got []any) {
	t.Helper()
	if len(got) != 1 {
		t.Fatalf("expected exactly one fatal event after the limit, got %d", len(got))
	}
	fatal, ok := got[0].(*events.ListenFatalError)
	if !ok {
		t.Fatalf("event type = %T, want *events.ListenFatalError", got[0])
	}
	if !errors.Is(fatal.Error, libgm.ErrPairingKeysRejected) {
		t.Fatalf("fatal error %v does not wrap libgm.ErrPairingKeysRejected", fatal.Error)
	}
}

// TestCompatGmessagesHMACFailureLimitFiresAtTwenty pins the consecutive-failure
// accounting that mautrix/gmessages#228 makes pre-pairing-aware: the fatal
// ErrPairingKeysRejected event fires on the 20th matching-source HMAC failure.
func TestCompatGmessagesHMACFailureLimitFiresAtTwenty(t *testing.T) {
	client, auth, ch := compatPairingClient(t)
	for seq := 1; seq < compatHMACFailureLimit; seq++ {
		client.HandleRPCMsg(compatUndecryptableMessage(auth, 0, seq))
	}
	if got := compatDrainEvents(ch); len(got) != 0 {
		t.Fatalf("fatal event fired before the limit: %v", got)
	}
	client.HandleRPCMsg(compatUndecryptableMessage(auth, 0, compatHMACFailureLimit))
	compatAssertKeysRejected(t, compatDrainEvents(ch))
}

// TestCompatGmessagesSuccessfulDecryptResetsStreak pins the reset side of the
// same accounting: one successful decrypt between failures prevents the fatal
// limit, so only consecutive mismatches count.
func TestCompatGmessagesSuccessfulDecryptResetsStreak(t *testing.T) {
	client, auth, ch := compatPairingClient(t)
	for seq := 1; seq < compatHMACFailureLimit; seq++ {
		client.HandleRPCMsg(compatUndecryptableMessage(auth, 0, seq))
	}
	// A message encrypted under the client's own keys decrypts successfully
	// and resets the consecutive-failure counter.
	valid, err := auth.RequestCrypto.Encrypt([]byte("compat valid payload"))
	if err != nil {
		t.Fatalf("encrypt valid payload: %v", err)
	}
	payload, err := proto.Marshal(&gmproto.RPCMessageData{EncryptedData: valid})
	if err != nil {
		t.Fatalf("marshal valid RPCMessageData: %v", err)
	}
	validMsg := compatUndecryptableMessage(auth, 0, compatHMACFailureLimit)
	validMsg.MessageData = payload
	client.HandleRPCMsg(validMsg)
	for seq := compatHMACFailureLimit + 1; seq < 2*compatHMACFailureLimit; seq++ {
		client.HandleRPCMsg(compatUndecryptableMessage(auth, 0, seq))
	}
	if got := compatDrainEvents(ch); len(got) != 0 {
		t.Fatalf("fatal fired despite a successful decrypt resetting the streak: %v", got)
	}
	// The final failure reaches the limit again.
	client.HandleRPCMsg(compatUndecryptableMessage(auth, 0, 2*compatHMACFailureLimit))
	compatAssertKeysRejected(t, compatDrainEvents(ch))
}

// TestCompatGmessagesForeignDevicesDoNotCount pins the source-ID guard that
// stays in place after #228: messages from other devices never accumulate
// toward the fatal limit.
func TestCompatGmessagesForeignDevicesDoNotCount(t *testing.T) {
	client, auth, ch := compatPairingClient(t)
	for seq := 1; seq <= compatHMACFailureLimit*2; seq++ {
		client.HandleRPCMsg(compatForeignMessage(auth, seq))
	}
	if got := compatDrainEvents(ch); len(got) != 0 {
		t.Fatalf("fatal fired for foreign-device failures that must not count: %v", got)
	}
}

// TestCompatGmessagesPrePairingFailuresStillKillSession documents the gap this
// port cannot close: mautrix/gmessages#228 exempts messages whose StartExecute
// timestamp precedes AuthData.DestPairedAt from the fatal limit, but pinned
// v0.2612.0 counts them, so a freshly paired session can die from queued
// pre-pairing traffic.
//
// This assertion intentionally FAILS once a mautrix-gmessages release
// containing #228 is adopted: at that point pre-pairing failures must be
// suppressed (no fatal event). Rewrite this test to expect zero events and
// treat the old expectation as the upgrade switch signal.
func TestCompatGmessagesPrePairingFailuresStillKillSession(t *testing.T) {
	client, auth, ch := compatPairingClient(t)
	pairedAt := time.Now()
	auth.DestPairedAt = pairedAt
	// startExecute strictly before DestPairedAt, non-zero, and small enough
	// for the int64 microsecond conversion in the upstream fix.
	prePairing := uint64(pairedAt.Add(-time.Minute).UnixMicro())
	for seq := 1; seq <= compatHMACFailureLimit; seq++ {
		client.HandleRPCMsg(compatUndecryptableMessage(auth, prePairing, seq))
	}
	// Observed v0.2612.0 behavior (the #228 bug): the pre-pairing messages
	// still count and the session dies.
	compatAssertKeysRejected(t, compatDrainEvents(ch))
	t.Logf("v0.2612.0 counts %d pre-pairing HMAC failures toward the fatal limit; mautrix/gmessages#228 must exempt them", compatHMACFailureLimit)
}

// TestCompatGmessagesZeroAndFarFutureStartExecuteArePostPairing pins the
// boundary semantics of the upstream isPrePairingMessage helper as expressed
// through observable accounting: a zero StartExecute and a timestamp beyond the
// int64 microsecond range must keep counting toward the fatal limit even after
// #228 lands, because only well-formed pre-pairing timestamps are exempted.
// Both cases already behave this way in v0.2612.0 (everything counts), so this
// test survives the upgrade unchanged.
func TestCompatGmessagesZeroAndFarFutureStartExecuteArePostPairing(t *testing.T) {
	client, auth, ch := compatPairingClient(t)
	auth.DestPairedAt = time.Now()
	// Zero timestamp: upstream treats this as post-pairing (counted).
	client.HandleRPCMsg(compatUndecryptableMessage(auth, 0, 1))
	// Timestamp above math.MaxInt64: upstream treats this as post-pairing
	// (counted) because the uint64 microsecond value overflows int64.
	farFuture := ^uint64(0)
	client.HandleRPCMsg(compatUndecryptableMessage(auth, farFuture, 2))
	for seq := 3; seq < compatHMACFailureLimit; seq++ {
		client.HandleRPCMsg(compatUndecryptableMessage(auth, 0, seq))
	}
	if got := compatDrainEvents(ch); len(got) != 0 {
		t.Fatalf("fatal fired before the limit while pinning boundary semantics: %v", got)
	}
	client.HandleRPCMsg(compatUndecryptableMessage(auth, 0, compatHMACFailureLimit))
	compatAssertKeysRejected(t, compatDrainEvents(ch))
}

// TestCompatGmessagesSessionOpenFailsOnKeysRejected pins the bridge-side
// connection contract for the event #228 reshapes: when the pinned library
// fires ErrPairingKeysRejected while a session is opening, OpenSession's wait
// path must surface a classifiable error instead of a timeout. With #228
// semantics upstream this becomes rarer for pre-pairing noise, but genuine key
// rejection must still fail fast here.
func TestCompatGmessagesSessionOpenFailsOnKeysRejected(t *testing.T) {
	fatal := &events.ListenFatalError{Error: fmt.Errorf("%w: %d data events in a row failed to decrypt",
		libgm.ErrPairingKeysRejected, compatHMACFailureLimit)}
	client := &fakeGMSessionClient{event: fatal}
	waitCtx, cancelWait := context.WithCancel(context.Background())
	sessionCtx, cancelSession := context.WithCancel(context.Background())
	defer cancelSession()
	defer cancelWait()

	err := connectAndWaitForSession(waitCtx, sessionCtx, client, 20*time.Millisecond)
	if err == nil {
		t.Fatal("session open succeeded despite ErrPairingKeysRejected fatal event")
	}
	if !errors.Is(err, libgm.ErrPairingKeysRejected) {
		t.Fatalf("session open error %v does not wrap libgm.ErrPairingKeysRejected", err)
	}
	if !strings.Contains(err.Error(), "session listener failed") {
		t.Fatalf("session open error %q lost the session listener prefix", err)
	}
}

// Compile-time guard that the fixture's assumptions about the pinned library
// still hold: the util package must still export the SignInGaia URL used by
// pairing diagnostics, and crypto.ErrHMACMismatch must remain the sentinel
// surfaced by RequestCrypto.Decrypt.
var (
	_ = util.SignInGaiaURL
	_ = crypto.ErrHMACMismatch
)
