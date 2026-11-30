package main

import (
	"context"
	"testing"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	gmutil "go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

type fakeGMSessionClient struct {
	handler    libgm.EventHandler
	event      any
	connectCtx context.Context
}

func (c *fakeGMSessionClient) SetEventHandler(handler libgm.EventHandler) {
	c.handler = handler
}

func (c *fakeGMSessionClient) Connect(ctx context.Context) error {
	c.connectCtx = ctx
	c.handler(c.event)
	return nil
}

func TestConnectAndWaitForSessionAcceptsFirstLongPoll(t *testing.T) {
	waitCtx, cancelWait := context.WithCancel(context.Background())
	sessionCtx, cancelSession := context.WithCancel(context.Background())
	defer cancelSession()

	client := &fakeGMSessionClient{event: &events.ListenRecovered{}}
	if err := connectAndWaitForSession(waitCtx, sessionCtx, client, 20*time.Millisecond); err != nil {
		t.Fatalf("first successful long poll was not accepted: %v", err)
	}
	if client.connectCtx != sessionCtx {
		t.Fatalf("Connect received wrong context; want sessionCtx so long-poll outlives HTTP request")
	}
	cancelWait()
	if err := client.connectCtx.Err(); err != nil {
		t.Fatalf("cancelling request waitCtx cancelled session context: %v", err)
	}
}

func TestPairedDeviceNameIsDitto(t *testing.T) {
	if got := gmutil.BrowserDetailsMessage.GetOS(); got != "Ditto" {
		t.Fatalf("BrowserDetailsMessage.OS = %q, want %q", got, "Ditto")
	}
}
