package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
)

// Exercise the bridge boundary independently of libgm's internal RPC waiters.
// A client may disappear after seeing the emoji and never poll the flow again.
func TestAbandonedGooglePairingExpiresAndClosesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pair := &trackedPairing{fakePairing: fakePairing{
			challenge: pairingChallenge{Kind: "emoji", Prompt: "🐢"},
		}}
		proto := &fakeProtocol{pair: pair}
		srv, err := newServer(testToken, proto, zerolog.Nop())
		if err != nil {
			t.Fatal(err)
		}
		defer srv.Close()

		initial := callJSON(t, srv, "/v1/connect", map[string]any{
			"credentials": map[string]string{"cookies": `{"SID":"fixture"}`},
		})
		var response struct {
			Challenge struct {
				State map[string]string
			}
		}
		if initial.Code != http.StatusOK || proto.lastMethod != pairingMethodGoogle {
			t.Fatal("expected a Google account pairing challenge")
		}
		if err := json.Unmarshal(initial.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		id := response.Challenge.State["flowID"]
		synctest.Wait()
		srv.flowsMu.Lock()
		flow := srv.flows[id]
		srv.flowsMu.Unlock()
		if id == "" || flow == nil {
			t.Fatal("missing pairing flow")
		}

		time.Sleep(pairingTTL - time.Second)
		synctest.Wait()
		select {
		case <-flow.result:
			t.Fatal("waiter exited before its deadline")
		default:
		}

		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case result, ok := <-flow.result:
			if !ok || !errors.Is(result.err, context.DeadlineExceeded) || result.session != "" {
				t.Fatal("expected a deadline error without a session")
			}
		default:
			t.Fatal("abandoned pairing waiter survived its deadline")
		}

		// Expiration is strict, so allow the next minute's cleanup sweep.
		time.Sleep(time.Minute)
		synctest.Wait()
		srv.flowsMu.Lock()
		_, retained := srv.flows[id]
		srv.flowsMu.Unlock()
		if retained || pair.closed.Load() != 1 {
			t.Fatal("expired pairing was not removed and closed exactly once")
		}
		poll := callJSON(t, srv, "/v1/connect", map[string]any{
			"credentials": map[string]string{"flowID": id},
		})
		if poll.Code != http.StatusGone || pair.closed.Load() != 1 {
			t.Fatal("late poll must return Gone without closing the pairing twice")
		}
	})
}
