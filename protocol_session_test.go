package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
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

type fakeGMSyncClient struct {
	byFolder    map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation
	byID        map[string]*gmproto.Conversation
	getErr      map[string]error
	messages    map[string][]*gmproto.Message
	fetchedIDs  []string
	sendStatus  gmproto.SendMessageResponse_Status
	getCalls    []string
}

func (f *fakeGMSyncClient) ListConversations(_ context.Context, req *gmproto.ListConversationsRequest) (*gmproto.ListConversationsResponse, error) {
	return &gmproto.ListConversationsResponse{Conversations: f.byFolder[req.GetFolder()]}, nil
}

func (f *fakeGMSyncClient) GetConversation(_ context.Context, id string) (*gmproto.Conversation, error) {
	f.getCalls = append(f.getCalls, id)
	if err := f.getErr[id]; err != nil {
		return nil, err
	}
	return f.byID[id], nil
}

func (f *fakeGMSyncClient) FetchMessages(_ context.Context, id string, _ int64, _ *gmproto.Cursor) (*gmproto.ListMessagesResponse, error) {
	f.fetchedIDs = append(f.fetchedIDs, id)
	return &gmproto.ListMessagesResponse{Messages: f.messages[id]}, nil
}

func (f *fakeGMSyncClient) SendMessage(_ context.Context, _ *gmproto.SendMessageRequest) (*gmproto.SendMessageResponse, error) {
	status := f.sendStatus
	if status == 0 {
		status = gmproto.SendMessageResponse_SUCCESS
	}
	return &gmproto.SendMessageResponse{Status: status}, nil
}

func (f *fakeGMSyncClient) Disconnect() {}

func TestSyncRechecksMissingCursorConversationAndSkipsSpamOrDeleted(t *testing.T) {
	now := time.Now().UTC()
	activeConv := &gmproto.Conversation{
		ConversationID:       "conv-active",
		Name:                 "Alex",
		Status:               gmproto.ConversationStatus_ACTIVE,
		LastMessageTimestamp: now.UnixMicro(),
	}
	spamConv := &gmproto.Conversation{
		ConversationID:       "conv-moved-to-spam",
		Name:                 "Spammer",
		Status:               gmproto.ConversationStatus_SPAM_FOLDER,
		LastMessageTimestamp: now.UnixMicro(),
	}
	client := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX: {activeConv},
		},
		byID: map[string]*gmproto.Conversation{
			"conv-moved-to-spam": spamConv,
		},
		messages: map[string][]*gmproto.Message{
			"conv-active": {{
				MessageID:      "m-active",
				ConversationID: "conv-active",
				Timestamp:      now.UnixMicro(),
				MessageInfo: []*gmproto.MessageInfo{{
					Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Hey!"}},
				}},
			}},
		},
	}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	cursor := syncCursor{
		Version:         cursorVersion,
		Phase:           cursorPhaseBatch,
		SinceMicros:     now.Add(-time.Hour).UnixMicro(),
		HighWaterMicros: now.UnixMicro(),
		ConversationIDs: []string{"conv-moved-to-spam", "conv-active"},
	}

	msgs, _, _, err := sess.Sync(context.Background(), cursor, nil, 50)
	if err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if len(client.getCalls) != 1 || client.getCalls[0] != "conv-moved-to-spam" {
		t.Fatalf("GetConversation calls = %v, want [conv-moved-to-spam]", client.getCalls)
	}
	if len(client.fetchedIDs) != 1 || client.fetchedIDs[0] != "conv-active" {
		t.Fatalf("FetchMessages calls = %v, want [conv-active] only", client.fetchedIDs)
	}
	if len(msgs) != 1 || msgs[0].ThreadID != "conv-active" {
		t.Fatalf("messages = %#v, want only conv-active", msgs)
	}

	// If GetConversation fails for a missing cursor conversation, Sync must return an error instead of fetching without status.
	client.getErr = map[string]error{"conv-moved-to-spam": errors.New("lookup failed")}
	client.fetchedIDs = nil
	if _, _, _, err := sess.Sync(context.Background(), cursor, nil, 50); err == nil {
		t.Fatal("expected error when GetConversation fails for missing cursor conversation")
	}
	if len(client.fetchedIDs) != 0 {
		t.Fatalf("FetchMessages should not be called after GetConversation error, got %v", client.fetchedIDs)
	}
}

func TestListConversationsPreservesArchivedStateForPaddedIDs(t *testing.T) {
	now := time.Now().UTC()
	archivedPadded := &gmproto.Conversation{
		ConversationID:       " conv-arch ",
		Name:                 "Old Thread",
		Status:               gmproto.ConversationStatus_ACTIVE,
		LastMessageTimestamp: now.UnixMicro(),
	}
	activeOlder := &gmproto.Conversation{
		ConversationID:       "conv-active",
		Name:                 "Active Friend",
		Status:               gmproto.ConversationStatus_ACTIVE,
		LastMessageTimestamp: now.Add(-time.Hour).UnixMicro(),
	}
	client := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX:   {activeOlder},
			gmproto.ListConversationsRequest_ARCHIVE: {archivedPadded},
		},
		messages: map[string][]*gmproto.Message{
			" conv-arch ": {{
				MessageID:      "m-arch",
				ConversationID: " conv-arch ",
				Timestamp:      now.UnixMicro(),
				MessageInfo: []*gmproto.MessageInfo{{
					Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Archived text"}},
				}},
			}},
		},
	}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	since := now.Add(-2 * time.Hour)
	msgs, threads, _, err := sess.Sync(context.Background(), syncCursor{}, &since, 50)
	if err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if len(threads) != 2 {
		t.Fatalf("threads = %d, want 2", len(threads))
	}
	if threads[0].ThreadID != "conv-active" || threads[0].Archived {
		t.Fatalf("threads[0] = %+v, want active thread sorted first", threads[0])
	}
	if threads[1].ThreadID != " conv-arch " || !threads[1].Archived {
		t.Fatalf("threads[1] = %+v, want padded archived thread with Archived=true", threads[1])
	}
	if len(msgs) != 1 || !msgs[0].ThreadArchived {
		t.Fatalf("msgs = %+v, want ThreadArchived=true on padded archived conversation", msgs)
	}
}

func TestSendSetsThreadArchivedForArchivedConversation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   gmproto.ConversationStatus
		archived bool
	}{
		{name: "archived", status: gmproto.ConversationStatus_ARCHIVED, archived: true},
		{name: "keep_archived", status: gmproto.ConversationStatus_KEEP_ARCHIVED, archived: true},
		{name: "active", status: gmproto.ConversationStatus_ACTIVE, archived: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeGMSyncClient{
				byID: map[string]*gmproto.Conversation{
					"conv-1": {ConversationID: "conv-1", Name: "Alex", Status: tc.status},
				},
			}
			sess := &libGMSession{client: client, logger: zerolog.Nop()}
			msg, err := sess.Send(context.Background(), "conv-1", "hello")
			if err != nil {
				t.Fatalf("Send failed: %v", err)
			}
			if msg.ThreadArchived != tc.archived {
				t.Fatalf("ThreadArchived = %v, want %v", msg.ThreadArchived, tc.archived)
			}
		})
	}
}
