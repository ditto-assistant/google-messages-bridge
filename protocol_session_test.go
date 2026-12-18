package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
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
	mu            sync.Mutex
	byFolder      map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation
	byID          map[string]*gmproto.Conversation
	getErr        map[string]error
	fetchErr      map[string]error
	messages      map[string][]*gmproto.Message
	cursors       map[string]*gmproto.Cursor
	fetchFn       func(id string, count int64, cursor *gmproto.Cursor) (*gmproto.ListMessagesResponse, error)
	fetchedIDs    []string
	listedFolders []gmproto.ListConversationsRequest_Folder
	sendStatus    gmproto.SendMessageResponse_Status
	lastSendReq   *gmproto.SendMessageRequest
	downloadData  []byte
	downloadErr   error
	uploadErr     error
	getCalls      []string
}

func (f *fakeGMSyncClient) ListConversations(_ context.Context, req *gmproto.ListConversationsRequest) (*gmproto.ListConversationsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listedFolders = append(f.listedFolders, req.GetFolder())
	return &gmproto.ListConversationsResponse{Conversations: f.byFolder[req.GetFolder()]}, nil
}

func (f *fakeGMSyncClient) GetConversation(_ context.Context, id string) (*gmproto.Conversation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls = append(f.getCalls, id)
	if err := f.getErr[id]; err != nil {
		return nil, err
	}
	return f.byID[id], nil
}

func (f *fakeGMSyncClient) FetchMessages(_ context.Context, id string, count int64, cursor *gmproto.Cursor) (*gmproto.ListMessagesResponse, error) {
	f.mu.Lock()
	f.fetchedIDs = append(f.fetchedIDs, id)
	fetchFn := f.fetchFn
	fetchErr := f.fetchErr[id]
	msgs := f.messages[id]
	cur := f.cursors[id]
	f.mu.Unlock()
	if fetchFn != nil {
		return fetchFn(id, count, cursor)
	}
	if fetchErr != nil {
		return nil, fetchErr
	}
	return &gmproto.ListMessagesResponse{Messages: msgs, Cursor: cur}, nil
}

func (f *fakeGMSyncClient) SendMessage(_ context.Context, req *gmproto.SendMessageRequest) (*gmproto.SendMessageResponse, error) {
	f.lastSendReq = req
	status := f.sendStatus
	if status == 0 {
		status = gmproto.SendMessageResponse_SUCCESS
	}
	return &gmproto.SendMessageResponse{Status: status}, nil
}

func (f *fakeGMSyncClient) DownloadMedia(_ context.Context, _ string, _ []byte) (io.ReadCloser, error) {
	if f.downloadErr != nil {
		return nil, f.downloadErr
	}
	return io.NopCloser(bytes.NewReader(f.downloadData)), nil
}

func (f *fakeGMSyncClient) UploadMedia(_ context.Context, data []byte, fileName, mime string) (*gmproto.MediaContent, error) {
	if f.uploadErr != nil {
		return nil, f.uploadErr
	}
	return &gmproto.MediaContent{
		MediaID:       "uploaded-media-id",
		MediaName:     fileName,
		MimeType:      mime,
		Size:          int64(len(data)),
		DecryptionKey: []byte("0123456789abcdef0123456789abcdef"),
	}, nil
}

func (f *fakeGMSyncClient) Disconnect() {}

func TestSyncRechecksMissingCursorConversationAndSkipsSpamOrDeleted(t *testing.T) {
	now := time.Now().UTC()
	client := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX: {{
				ConversationID:       "conv-active",
				Name:                 "Alex",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.UnixMicro(),
			}},
		},
		byID: map[string]*gmproto.Conversation{
			"conv-moved-to-spam": {
				ConversationID:       "conv-moved-to-spam",
				Name:                 "Spammer",
				Status:               gmproto.ConversationStatus_SPAM_FOLDER,
				LastMessageTimestamp: now.UnixMicro(),
			},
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
	var logBuf bytes.Buffer
	sess := &libGMSession{client: client, logger: zerolog.New(&logBuf)}
	cursor := syncCursor{
		Version:         cursorVersion,
		Phase:           cursorPhaseBatch,
		SinceMicros:     now.Add(-time.Hour).UnixMicro(),
		HighWaterMicros: now.UnixMicro(),
		ConversationIDs: []string{"conv-moved-to-spam", "conv-active"},
	}

	msgs, _, _, err := sess.Sync(context.Background(), cursor, nil, 50, syncModeDefault)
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
	if !strings.Contains(logBuf.String(), `"dropped_spam_conversations":1`) {
		t.Fatalf("sync log missing late spam drop count: %s", logBuf.String())
	}

	// If GetConversation fails for a missing cursor conversation, Sync must return an error instead of fetching without status.
	client.getErr = map[string]error{"conv-moved-to-spam": errors.New("lookup failed")}
	client.fetchedIDs = nil
	if _, _, _, err := sess.Sync(context.Background(), cursor, nil, 50, syncModeDefault); err == nil {
		t.Fatal("expected error when GetConversation fails for missing cursor conversation")
	}
	if len(client.fetchedIDs) != 0 {
		t.Fatalf("FetchMessages should not be called after GetConversation error, got %v", client.fetchedIDs)
	}
}

func TestSyncMissingCursorRechecksRespectProtocolCallBudget(t *testing.T) {
	now := time.Now().UTC()
	byID := make(map[string]*gmproto.Conversation, maxProtocolCallsPerSync+5)
	ids := make([]string, 0, maxProtocolCallsPerSync+5)
	for i := 0; i < maxProtocolCallsPerSync+5; i++ {
		id := fmt.Sprintf("spam-%d", i)
		ids = append(ids, id)
		byID[id] = &gmproto.Conversation{
			ConversationID:       id,
			Name:                 id,
			Status:               gmproto.ConversationStatus_SPAM_FOLDER,
			LastMessageTimestamp: now.UnixMicro(),
		}
	}
	client := &fakeGMSyncClient{byID: byID}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	cursor := syncCursor{
		Version:         cursorVersion,
		Phase:           cursorPhaseBatch,
		SinceMicros:     now.Add(-time.Hour).UnixMicro(),
		HighWaterMicros: now.UnixMicro(),
		ConversationIDs: ids,
	}

	_, _, nextCursor, err := sess.Sync(context.Background(), cursor, nil, 50, syncModeDefault)
	if err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if len(client.getCalls) != maxProtocolCallsPerSync {
		t.Fatalf("GetConversation calls = %d, want capped at %d", len(client.getCalls), maxProtocolCallsPerSync)
	}
	if nextCursor.ConversationIndex != maxProtocolCallsPerSync {
		t.Fatalf("nextCursor.ConversationIndex = %d, want %d", nextCursor.ConversationIndex, maxProtocolCallsPerSync)
	}
}

func TestSyncPreservesArchiveFolderStateAcrossCursorFallback(t *testing.T) {
	now := time.Now().UTC()
	// First sync lists an ACTIVE-status conversation inside ARCHIVE plus an INBOX thread;
	// limit=1 stops after the INBOX thread, saving the ARCHIVE thread ID in the cursor.
	client := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX: {{
				ConversationID:       "conv-inbox",
				Name:                 "Inbox Friend",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.UnixMicro(),
			}},
			gmproto.ListConversationsRequest_ARCHIVE: {{
				ConversationID:       "conv-archive-folder",
				Name:                 "Archived Vendor",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.UnixMicro(),
			}},
		},
		messages: map[string][]*gmproto.Message{
			"conv-inbox": {{
				MessageID:      "m-inbox",
				ConversationID: "conv-inbox",
				Timestamp:      now.UnixMicro(),
				MessageInfo: []*gmproto.MessageInfo{{
					Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Hi"}},
				}},
			}},
			"conv-archive-folder": {{
				MessageID:      "m-arch",
				ConversationID: "conv-archive-folder",
				Timestamp:      now.UnixMicro(),
				MessageInfo: []*gmproto.MessageInfo{{
					Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Old receipt"}},
				}},
			}},
		},
	}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	since := now.Add(-time.Hour)
	_, _, savedCursor, err := sess.Sync(context.Background(), syncCursor{}, &since, 1, syncModeDefault)
	if err != nil {
		t.Fatalf("first Sync failed: %v", err)
	}
	if !savedCursor.isArchived("conv-archive-folder") {
		t.Fatalf("savedCursor.ArchivedIDs = %v, want conv-archive-folder", savedCursor.ArchivedIDs)
	}

	// On the next sync, conv-archive-folder drops out of ListConversations and is fetched via GetConversation with ACTIVE status.
	client.byFolder = nil
	client.byID = map[string]*gmproto.Conversation{
		"conv-archive-folder": {
			ConversationID:       "conv-archive-folder",
			Name:                 "Archived Vendor",
			Status:               gmproto.ConversationStatus_ACTIVE,
			LastMessageTimestamp: now.UnixMicro(),
		},
	}
	msgs, _, _, err := sess.Sync(context.Background(), savedCursor, nil, 10, syncModeDefault)
	if err != nil {
		t.Fatalf("second Sync failed: %v", err)
	}
	if len(msgs) != 1 || msgs[0].ThreadID != "conv-archive-folder" || !msgs[0].ThreadArchived {
		t.Fatalf("second Sync msgs = %+v, want ThreadArchived=true preserved via cursor", msgs)
	}
}

func TestListConversationsPreservesArchivedStateForPaddedIDs(t *testing.T) {
	now := time.Now().UTC()
	client := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX: {{
				ConversationID:       "conv-active",
				Name:                 "Active Friend",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.Add(-time.Hour).UnixMicro(),
			}},
			gmproto.ListConversationsRequest_ARCHIVE: {{
				ConversationID:       " conv-arch ",
				Name:                 "Old Thread",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.UnixMicro(),
			}},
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
	msgs, threads, _, err := sess.Sync(context.Background(), syncCursor{}, &since, 50, syncModeDefault)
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
			msg, err := sess.Send(context.Background(), "conv-1", "hello", nil)
			if err != nil {
				t.Fatalf("Send failed: %v", err)
			}
			if msg.ThreadArchived != tc.archived {
				t.Fatalf("ThreadArchived = %v, want %v", msg.ThreadArchived, tc.archived)
			}
		})
	}
}

func TestSessionSendWithAttachmentsAndDownloadMedia(t *testing.T) {
	client := &fakeGMSyncClient{
		byID: map[string]*gmproto.Conversation{
			"conv-1": {ConversationID: "conv-1", Name: "Alex", Status: gmproto.ConversationStatus_ACTIVE},
		},
		downloadData: []byte("hello-image-bytes"),
	}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	msg, err := sess.Send(context.Background(), "conv-1", "check this out", []sendAttachment{{
		Name:        "pic.jpg",
		ContentType: "image/jpeg",
		Data:        base64.StdEncoding.EncodeToString([]byte("raw-jpeg")),
	}})
	if err != nil {
		t.Fatalf("Send with attachment failed: %v", err)
	}
	if len(msg.Attachments) != 1 || msg.Attachments[0].MediaID != "uploaded-media-id" || msg.Attachments[0].Type != "image" {
		t.Fatalf("unexpected sent attachments: %#v", msg.Attachments)
	}
	if len(client.lastSendReq.GetMessagePayload().GetMessageInfo()) != 2 {
		t.Fatalf("expected 2 MessageInfo entries (media + text), got %d", len(client.lastSendReq.GetMessagePayload().GetMessageInfo()))
	}
	gotBytes, err := sess.DownloadMedia(context.Background(), "m1", []byte("key"))
	if err != nil || !bytes.Equal(gotBytes, []byte("hello-image-bytes")) {
		t.Fatalf("DownloadMedia = (%q, %v)", gotBytes, err)
	}

	// Verify live-event byte budget evicts oldest large inline payloads.
	sess.liveMu.Lock()
	sess.liveMessages = make(map[string]rawMessage)
	bigInline := strings.Repeat("A", 3<<20)
	baseTS := time.Now().UTC()
	for i := range 5 {
		id := fmt.Sprintf("live-big-%d", i)
		sess.liveMessages[id] = rawMessage{
			MessageID:   id,
			ThreadID:    "conv-1",
			Timestamp:   baseTS.Add(time.Duration(i) * time.Second),
			Attachments: []attachment{{Type: "image", InlineData: bigInline}},
		}
		sess.trimLiveMessagesLocked()
	}
	bufferedCount := len(sess.liveMessages)
	sess.liveMu.Unlock()
	if bufferedCount > 2 {
		t.Fatalf("liveMessages byte budget not enforced: count = %d, want <= 2", bufferedCount)
	}
}

func TestStrategicCatalogSyncAndOnDemandThreadFetch(t *testing.T) {
	now := time.Now().UTC()
	oldTS := now.Add(-120 * 24 * time.Hour)
	client := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX: {
				{
					ConversationID:       "conv-recent",
					Name:                 "Recent Friend",
					Status:               gmproto.ConversationStatus_ACTIVE,
					LastMessageTimestamp: now.UnixMicro(),
				},
				{
					ConversationID:       "conv-old",
					Name:                 "Old Contact",
					Status:               gmproto.ConversationStatus_ACTIVE,
					LastMessageTimestamp: oldTS.UnixMicro(),
				},
			},
		},
		messages: map[string][]*gmproto.Message{
			"conv-old": {{
				MessageID:      "m-old-1",
				ConversationID: "conv-old",
				Timestamp:      oldTS.UnixMicro(),
				MessageInfo: []*gmproto.MessageInfo{{
					Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Long ago"}},
				}},
			}},
		},
		cursors: map[string]*gmproto.Cursor{
			"conv-old": {LastItemID: "m-old-1"},
		},
	}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}

	// 1. Catalog mode returns all contacts/threads with zero FetchMessages calls.
	msgs, threads, cur, err := sess.Sync(context.Background(), syncCursor{}, nil, 50, syncModeCatalog)
	if err != nil {
		t.Fatalf("catalog Sync failed: %v", err)
	}
	if len(threads) != 2 {
		t.Fatalf("threads = %d, want 2", len(threads))
	}
	if len(client.fetchedIDs) != 0 {
		t.Fatalf("catalog Sync called FetchMessages on %v, want none", client.fetchedIDs)
	}
	if len(msgs) != 0 || cur.Phase != cursorPhaseLive {
		t.Fatalf("msgs=%d phase=%q, want 0 and live", len(msgs), cur.Phase)
	}

	// 2. On-demand FetchThreadMessages for an old conversation returns messages
	// beyond the 30-day window and uses the cached conversation (0 GetConversation calls).
	threadMsgs, threadMeta, nextCur, hasMore, err := sess.FetchThreadMessages(context.Background(), "conv-old", "", 50)
	if err != nil {
		t.Fatalf("FetchThreadMessages failed: %v", err)
	}
	if len(client.getCalls) != 0 {
		t.Fatalf("expected cached conversation, got GetConversation calls %v", client.getCalls)
	}
	if len(threadMsgs) != 1 || threadMsgs[0].MessageID != "m-old-1" {
		t.Fatalf("threadMsgs = %+v, want m-old-1", threadMsgs)
	}
	if threadMeta == nil || threadMeta.ThreadName != "Old Contact" {
		t.Fatalf("threadMeta = %+v", threadMeta)
	}
	if !hasMore || nextCur == "" {
		t.Fatalf("hasMore=%v nextCur=%q, want pagination cursor", hasMore, nextCur)
	}
}

func TestInitialDefaultSyncSkipsAncientThreadsFromBackfillQueue(t *testing.T) {
	now := time.Now().UTC()
	client := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX: {
				{
					ConversationID:       "conv-recent",
					Name:                 "Recent",
					Status:               gmproto.ConversationStatus_ACTIVE,
					LastMessageTimestamp: now.UnixMicro(),
				},
				{
					ConversationID:       "conv-ancient",
					Name:                 "Ancient",
					Status:               gmproto.ConversationStatus_ACTIVE,
					LastMessageTimestamp: now.Add(-90 * 24 * time.Hour).UnixMicro(),
				},
			},
		},
		messages: map[string][]*gmproto.Message{
			"conv-recent": {{
				MessageID:      "m-1",
				ConversationID: "conv-recent",
				Timestamp:      now.UnixMicro(),
				MessageInfo: []*gmproto.MessageInfo{{
					Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Recent"}},
				}},
			}},
		},
	}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	msgs, threads, _, err := sess.Sync(context.Background(), syncCursor{}, nil, 50, syncModeDefault)
	if err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if len(threads) != 2 {
		t.Fatalf("threads = %d, want both in catalog", len(threads))
	}
	if len(client.fetchedIDs) != 1 || client.fetchedIDs[0] != "conv-recent" {
		t.Fatalf("fetchedIDs = %v, want only [conv-recent]", client.fetchedIDs)
	}
	if len(msgs) != 1 {
		t.Fatalf("msgs = %d, want 1", len(msgs))
	}
}

func TestLiveEventBufferSurvivesFailedSyncAndDrainsOnSuccess(t *testing.T) {
	now := time.Now().UTC()
	client := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX: {{
				ConversationID:       "conv-1",
				Name:                 "Alex",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.UnixMicro(),
			}},
		},
		fetchErr: map[string]error{
			"conv-1": events.HTTPError{
				Action: "fetch",
				Resp: &http.Response{
					StatusCode: http.StatusTooManyRequests,
					Header:     http.Header{"Retry-After": []string{"45"}},
				},
			},
		},
	}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	sess.handleLiveEvent(&gmproto.Conversation{
		ConversationID:       "conv-1",
		Name:                 "Alex",
		Status:               gmproto.ConversationStatus_ACTIVE,
		LastMessageTimestamp: now.UnixMicro(),
	})
	sess.handleLiveEvent(&libgm.WrappedMessage{
		Message: &gmproto.Message{
			MessageID:      "m-live-1",
			ConversationID: "conv-1",
			Timestamp:      now.UnixMicro(),
			MessageInfo: []*gmproto.MessageInfo{{
				Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Live push!"}},
			}},
		},
	})
	// Old replayed events must be ignored.
	sess.handleLiveEvent(&libgm.WrappedMessage{
		IsOld: true,
		Message: &gmproto.Message{
			MessageID:      "m-old-ignored",
			ConversationID: "conv-1",
			Timestamp:      now.Add(-time.Hour).UnixMicro(),
			MessageInfo: []*gmproto.MessageInfo{{
				Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Old"}},
			}},
		},
	})

	// Live sync hits 429 on FetchMessages -> returns rateLimitError and keeps live buffer intact.
	_, _, _, err := sess.Sync(context.Background(), syncCursor{Version: cursorVersion, Phase: cursorPhaseLive, AfterMicros: now.Add(-time.Minute).UnixMicro()}, nil, 50, syncModeLive)
	var rlErr *rateLimitError
	if !errors.As(err, &rlErr) || rlErr.RetryAfter != 45*time.Second {
		t.Fatalf("expected 45s rateLimitError, got %v", err)
	}
	// Live mode only queried INBOX, not ARCHIVE.
	if len(client.listedFolders) != 1 || client.listedFolders[0] != gmproto.ListConversationsRequest_INBOX {
		t.Fatalf("live mode listed folders %v, want INBOX only", client.listedFolders)
	}

	// Clear error -> subsequent live sync delivers the preserved live push message.
	delete(client.fetchErr, "conv-1")
	msgs, _, _, err := sess.Sync(context.Background(), syncCursor{Version: cursorVersion, Phase: cursorPhaseLive, AfterMicros: now.Add(-time.Minute).UnixMicro()}, nil, 50, syncModeLive)
	if err != nil {
		t.Fatalf("recovery live Sync failed: %v", err)
	}
	if len(msgs) != 1 || msgs[0].MessageID != "m-live-1" {
		t.Fatalf("msgs = %+v, want preserved live push m-live-1", msgs)
	}
}

func TestFetchThreadMessagesCapsMergedLiveEventsToLimit(t *testing.T) {
	now := time.Now().UTC()
	client := &fakeGMSyncClient{
		byID: map[string]*gmproto.Conversation{
			"conv-1": {
				ConversationID:       "conv-1",
				Name:                 "Alex",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.UnixMicro(),
			},
		},
		messages: map[string][]*gmproto.Message{
			"conv-1": {
				{
					MessageID:      "m-rpc-1",
					ConversationID: "conv-1",
					Timestamp:      now.Add(-2 * time.Minute).UnixMicro(),
					MessageInfo: []*gmproto.MessageInfo{{
						Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "RPC 1"}},
					}},
				},
				{
					MessageID:      "m-rpc-2",
					ConversationID: "conv-1",
					Timestamp:      now.Add(-1 * time.Minute).UnixMicro(),
					MessageInfo: []*gmproto.MessageInfo{{
						Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "RPC 2"}},
					}},
				},
			},
		},
	}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	// Buffer two live events: one older (will be capped out) and one newest (will be returned).
	sess.handleLiveEvent(&libgm.WrappedMessage{
		Message: &gmproto.Message{
			MessageID:      "m-live-old",
			ConversationID: "conv-1",
			Timestamp:      now.Add(-3 * time.Minute).UnixMicro(),
			MessageInfo: []*gmproto.MessageInfo{{
				Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Live older"}},
			}},
		},
	})
	sess.handleLiveEvent(&libgm.WrappedMessage{
		Message: &gmproto.Message{
			MessageID:      "m-live-new",
			ConversationID: "conv-1",
			Timestamp:      now.UnixMicro(),
			MessageInfo: []*gmproto.MessageInfo{{
				Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Live newest"}},
			}},
		},
	})

	msgs, _, _, _, err := sess.FetchThreadMessages(context.Background(), "conv-1", "", 2)
	if err != nil {
		t.Fatalf("FetchThreadMessages failed: %v", err)
	}
	if len(msgs) != 2 {
		t.Fatalf("len(msgs) = %d, want 2 (capped to requested limit)", len(msgs))
	}
	// Full RPC page must be kept intact (never evicted past nextCursor); live events remain buffered.
	if msgs[0].MessageID != "m-rpc-1" || msgs[1].MessageID != "m-rpc-2" {
		t.Fatalf("msgs = [%s, %s], want [m-rpc-1, m-rpc-2]", msgs[0].MessageID, msgs[1].MessageID)
	}
	remaining, _ := sess.peekLiveEvents(10, "conv-1")
	if len(remaining) != 2 {
		t.Fatalf("remaining buffered live events = %d, want both unreturned live events preserved", len(remaining))
	}

	// With remaining capacity (limit=3), one live event fills the free slot and is acked while the other stays buffered.
	msgs3, _, _, _, err := sess.FetchThreadMessages(context.Background(), "conv-1", "", 3)
	if err != nil {
		t.Fatalf("FetchThreadMessages(limit=3) failed: %v", err)
	}
	if len(msgs3) != 3 {
		t.Fatalf("len(msgs3) = %d, want 3", len(msgs3))
	}
	remainingAfter3, _ := sess.peekLiveEvents(10, "conv-1")
	if len(remainingAfter3) != 1 {
		t.Fatalf("remainingAfter3 = %d, want 1 live event still buffered", len(remainingAfter3))
	}
}

func TestCatalogSyncLeavesAfterMicrosUnsetForInitialBackfill(t *testing.T) {
	now := time.Now().UTC()
	tenDaysAgo := now.Add(-10 * 24 * time.Hour)
	client := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX: {{
				ConversationID:       "conv-10d",
				Name:                 "Alex",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: tenDaysAgo.UnixMicro(),
			}},
		},
		messages: map[string][]*gmproto.Message{
			"conv-10d": {{
				MessageID:      "m-10d",
				ConversationID: "conv-10d",
				Timestamp:      tenDaysAgo.UnixMicro(),
				MessageInfo: []*gmproto.MessageInfo{{
					Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Ten days ago"}},
				}},
			}},
		},
	}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}

	_, _, catCursor, err := sess.Sync(context.Background(), syncCursor{}, nil, 50, syncModeCatalog)
	if err != nil {
		t.Fatalf("catalog Sync failed: %v", err)
	}
	if catCursor.AfterMicros != 0 {
		t.Fatalf("catalog cursor AfterMicros = %d, want 0 so initial default backfill is not skipped", catCursor.AfterMicros)
	}

	// Follow-up default-mode sync must still backfill the 10-day-old thread.
	msgs, _, _, err := sess.Sync(context.Background(), catCursor, nil, 50, syncModeDefault)
	if err != nil {
		t.Fatalf("default Sync after catalog failed: %v", err)
	}
	if len(msgs) != 1 || msgs[0].MessageID != "m-10d" {
		t.Fatalf("msgs = %+v, want 10-day-old message backfilled", msgs)
	}
}

func TestLiveSyncPreservesBatchCursorAndPagesWithinWindow(t *testing.T) {
	now := time.Now().UTC()
	anchor := now.Add(-10 * time.Minute)
	// Build 60 messages newer than anchor across three 20-message pages (newest first).
	allMsgs := make([]*gmproto.Message, 0, 60)
	for i := 59; i >= 0; i-- {
		allMsgs = append(allMsgs, &gmproto.Message{
			MessageID:      fmt.Sprintf("m-%02d", i),
			ConversationID: "conv-busy",
			Timestamp:      anchor.Add(time.Duration(i+1) * time.Second).UnixMicro(),
			MessageInfo: []*gmproto.MessageInfo{{
				Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: fmt.Sprintf("Msg %d", i)}},
			}},
		})
	}

	client := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX: {{
				ConversationID:       "conv-busy",
				Name:                 "Busy Chat",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.UnixMicro(),
			}},
		},
		fetchFn: func(_ string, count int64, cursor *gmproto.Cursor) (*gmproto.ListMessagesResponse, error) {
			offset := 0
			if cursor != nil {
				_, _ = fmt.Sscanf(cursor.GetLastItemID(), "offset-%d", &offset)
			}
			end := offset + min(int(count), 30)
			if end > len(allMsgs) {
				end = len(allMsgs)
			}
			var next *gmproto.Cursor
			if end < len(allMsgs) {
				next = &gmproto.Cursor{LastItemID: fmt.Sprintf("offset-%d", end)}
			}
			return &gmproto.ListMessagesResponse{
				Messages: allMsgs[offset:end],
				Cursor:   next,
			}, nil
		},
	}
	sess := &libGMSession{client: client, logger: zerolog.Nop()}

	// 1. Live sync with limit=50 stops before draining the final 10 messages, saves exact next cursor, and resumes with zero replay.
	startCursor := syncCursor{Version: cursorVersion, Phase: cursorPhaseLive, AfterMicros: anchor.UnixMicro()}
	msgs50, _, cur50, err := sess.Sync(context.Background(), startCursor, nil, 50, syncModeLive)
	if err != nil {
		t.Fatalf("live Sync (limit 50) failed: %v", err)
	}
	if len(msgs50) != 50 {
		t.Fatalf("len(msgs50) = %d, want 50", len(msgs50))
	}
	if cur50.AfterMicros != startCursor.AfterMicros {
		t.Fatalf("AfterMicros advanced from %d to %d despite unfetched messages in window", startCursor.AfterMicros, cur50.AfterMicros)
	}
	if cur50.MessageCursor == "" || len(cur50.ConversationIDs) != 1 {
		t.Fatalf("expected live resume progress saved in cursor, got %+v", cur50)
	}
	// Resuming with cur50 drains the exact remaining 10 messages (zero duplicates) and advances AfterMicros.
	msgsRest, _, curDone, err := sess.Sync(context.Background(), cur50, nil, 50, syncModeLive)
	if err != nil {
		t.Fatalf("resumed live Sync failed: %v", err)
	}
	if len(msgsRest) != 10 {
		t.Fatalf("len(msgsRest) = %d, want exact remaining 10 messages without replay", len(msgsRest))
	}
	if curDone.AfterMicros <= startCursor.AfterMicros || len(curDone.ConversationIDs) != 0 {
		t.Fatalf("expected resumed live sync to finish and advance AfterMicros, got %+v", curDone)
	}

	// 1b. Invalid live MessageCursor must return an error instead of silently restarting.
	badCursor := cur50
	badCursor.MessageCursor = "!!!not-valid-base64!!!"
	if _, _, _, err := sess.Sync(context.Background(), badCursor, nil, 50, syncModeLive); err == nil {
		t.Fatalf("expected error on invalid resumed live MessageCursor")
	}

	// 2. Live sync with limit=100 pages through both pages, returning all 60 messages and advancing AfterMicros.
	msgs100, _, cur100, err := sess.Sync(context.Background(), startCursor, nil, 100, syncModeLive)
	if err != nil {
		t.Fatalf("live Sync (limit 100) failed: %v", err)
	}
	if len(msgs100) != 60 {
		t.Fatalf("len(msgs100) = %d, want 60", len(msgs100))
	}
	if cur100.AfterMicros <= startCursor.AfterMicros {
		t.Fatalf("expected AfterMicros to advance after draining window, got %d <= %d", cur100.AfterMicros, startCursor.AfterMicros)
	}

	// 3. Passing an in-progress batch cursor into live sync must preserve cursorPhaseBatch verbatim.
	batchCursor := syncCursor{
		Version:           cursorVersion,
		Phase:             cursorPhaseBatch,
		SinceMicros:       now.Add(-24 * time.Hour).UnixMicro(),
		HighWaterMicros:   now.UnixMicro(),
		ConversationIDs:   []string{"conv-busy", "conv-other"},
		ConversationIndex: 1,
	}
	_, _, preserved, err := sess.Sync(context.Background(), batchCursor, nil, 100, syncModeLive)
	if err != nil {
		t.Fatalf("live Sync with batch cursor failed: %v", err)
	}
	if preserved.Phase != cursorPhaseBatch || preserved.ConversationIndex != 1 || len(preserved.ConversationIDs) != 2 {
		t.Fatalf("batch cursor was clobbered by live sync: got %+v", preserved)
	}
}

func TestClassifyRateLimitIgnoresGenericPhrases(t *testing.T) {
	http429 := events.HTTPError{
		Action: "fetch",
		Resp: &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{"Retry-After": []string{"30"}},
		},
	}
	var rlErr *rateLimitError
	if !errors.As(classifyRateLimit(http429), &rlErr) || rlErr.RetryAfter != 30*time.Second {
		t.Fatalf("expected HTTP 429 to classify as 30s rateLimitError")
	}

	rlErr = nil
	if !errors.As(classifyRateLimit(errors.New("rpc error: code = RESOURCE_EXHAUSTED")), &rlErr) {
		t.Fatalf("expected RESOURCE_EXHAUSTED to classify as rateLimitError")
	}

	for _, text := range []string{"phone reported status 429 in text", "message says too many requests", "http 429 note"} {
		rlErr = nil
		if errors.As(classifyRateLimit(errors.New(text)), &rlErr) {
			t.Fatalf("unexpected rateLimitError classification for generic error text %q", text)
		}
	}
}

func TestLibGMSessionFatalEventMarksDeadAndConvCacheBounded(t *testing.T) {
	sess := &libGMSession{client: &fakeGMSyncClient{}, logger: zerolog.Nop()}
	if !sess.Alive() {
		t.Fatal("fresh session should be alive")
	}
	sess.handleLiveEvent(&events.ListenFatalError{Error: errors.New("tachyon dead")})
	if sess.Alive() {
		t.Fatal("session must report Alive()=false after ListenFatalError")
	}

	// Verify convCache stays bounded at maxConvCacheEntries.
	for i := range maxConvCacheEntries + 50 {
		id := fmt.Sprintf("conv-%d", i)
		sess.putCachedConversation(id, &gmproto.Conversation{ConversationID: id}, false)
	}
	sess.liveMu.Lock()
	cacheLen := len(sess.convCache)
	sess.liveMu.Unlock()
	if cacheLen > maxConvCacheEntries {
		t.Fatalf("convCache len = %d, want <= %d", cacheLen, maxConvCacheEntries)
	}
}

func TestMergeThreadsPropagatesAuthoritativeArchiveTransitions(t *testing.T) {
	t1 := time.Unix(100, 0).UTC()
	t2 := time.Unix(200, 0).UTC()
	base := []conversationThread{
		{ThreadID: "c1", ThreadName: "Alice", ThreadKind: "dm", LastMessageAt: t1, Archived: false},
		{ThreadID: "c2", ThreadName: "Bob", ThreadKind: "dm", LastMessageAt: t1, Archived: true},
	}
	live := []conversationThread{
		{ThreadID: "c1", ThreadName: "Alice", ThreadKind: "dm", LastMessageAt: t2, Archived: true, authoritativeStatus: true},
		{ThreadID: "c2", ThreadName: "Bob", ThreadKind: "dm", LastMessageAt: t2, Archived: false, authoritativeStatus: false},
	}
	merged := mergeThreads(base, live)
	byID := make(map[string]conversationThread, len(merged))
	for _, th := range merged {
		byID[th.ThreadID] = th
	}
	if !byID["c1"].Archived {
		t.Fatal("expected authoritative live archive transition to set c1.Archived=true")
	}
	if !byID["c2"].Archived {
		t.Fatal("expected non-authoritative live message event not to clobber c2.Archived=true")
	}
}

func TestDefaultSyncPreservesUndeliveredLiveMessagesAndGuardsMidPageLimit(t *testing.T) {
	now := time.Now().UTC()
	fake := &fakeGMSyncClient{
		byFolder: map[gmproto.ListConversationsRequest_Folder][]*gmproto.Conversation{
			gmproto.ListConversationsRequest_INBOX: {
				{
					ConversationID:       "conv-1",
					Name:                 "Alex",
					LastMessageTimestamp: now.UnixMicro(),
					Status:               gmproto.ConversationStatus_ACTIVE,
				},
			},
		},
		messages: map[string][]*gmproto.Message{
			"conv-1": {
				{MessageID: "m-1", ConversationID: "conv-1", Timestamp: now.Add(-1 * time.Minute).UnixMicro(), MessageInfo: []*gmproto.MessageInfo{{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "one"}}}}},
				{MessageID: "m-2", ConversationID: "conv-1", Timestamp: now.Add(-2 * time.Minute).UnixMicro(), MessageInfo: []*gmproto.MessageInfo{{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "two"}}}}},
			},
		},
		fetchFn: func(_ string, _ int64, cur *gmproto.Cursor) (*gmproto.ListMessagesResponse, error) {
			if cur == nil || cur.GetLastItemID() == "" {
				return &gmproto.ListMessagesResponse{
					Messages: []*gmproto.Message{
						{MessageID: "m-1", ConversationID: "conv-1", Timestamp: now.Add(-1 * time.Minute).UnixMicro(), MessageInfo: []*gmproto.MessageInfo{{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "one"}}}}},
						{MessageID: "m-2", ConversationID: "conv-1", Timestamp: now.Add(-2 * time.Minute).UnixMicro(), MessageInfo: []*gmproto.MessageInfo{{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "two"}}}}},
					},
					Cursor: &gmproto.Cursor{LastItemID: "cursor-next"},
				}, nil
			}
			if cur.GetLastItemID() == "cursor-next" {
				return &gmproto.ListMessagesResponse{
					Messages: []*gmproto.Message{
						{MessageID: "m-3", ConversationID: "conv-1", Timestamp: now.Add(-3 * time.Minute).UnixMicro(), MessageInfo: []*gmproto.MessageInfo{{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "three"}}}}},
					},
				}, nil
			}
			return &gmproto.ListMessagesResponse{}, nil
		},
	}
	sess := &libGMSession{client: fake, logger: zerolog.Nop()}
	sess.liveMessages = map[string]rawMessage{
		"live-1": {MessageID: "live-1", ThreadID: "conv-1", Timestamp: now.Add(-10 * time.Second), Text: "l1"},
		"live-2": {MessageID: "live-2", ThreadID: "conv-1", Timestamp: now.Add(-5 * time.Second), Text: "l2"},
	}

	// 1. With limit=1, only 1 live message can be delivered; the other must NOT be acked/dropped.
	msgs, _, cur1, err := sess.Sync(context.Background(), syncCursor{}, nil, 1, syncModeDefault)
	if err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("len(msgs) = %d, want 1", len(msgs))
	}
	sess.liveMu.Lock()
	remaining := len(sess.liveMessages)
	sess.liveMu.Unlock()
	if remaining != 1 {
		t.Fatalf("remaining live messages = %d, want 1 (undelivered live message was dropped)", remaining)
	}

	// 2. Mid-page limit hit (2 messages on page, limit=1 remaining after draining the 2nd live msg):
	// cursor.MessageCursor must stay on this page with MessagePageSkipIDs=["m-1"] so the next sync
	// resumes cleanly even if a new message arrives at the head or m-1 is deleted.
	msgs2, _, cur2, err := sess.Sync(context.Background(), cur1, nil, 2, syncModeDefault)
	if err != nil {
		t.Fatalf("Sync 2 failed: %v", err)
	}
	if len(msgs2) != 2 {
		t.Fatalf("len(msgs2) = %d, want 2", len(msgs2))
	}
	if cur2.MessageCursor != "" || len(cur2.MessagePageSkipIDs) != 1 || cur2.MessagePageSkipIDs[0] != pageSkipToken("m-1") {
		t.Fatalf("cur2 = (%q, skip=%v), want (\"\", [%s])", cur2.MessageCursor, cur2.MessagePageSkipIDs, pageSkipToken("m-1"))
	}
	// Simulate a shifted page where a brand-new message m-0 arrived at the front AND m-1 was deleted:
	// follow-up sync must deliver BOTH m-0 and m-2 without skipping either, then page 2 (m-3).
	fake.fetchFn = func(_ string, _ int64, cur *gmproto.Cursor) (*gmproto.ListMessagesResponse, error) {
		if cur == nil || cur.GetLastItemID() == "" {
			return &gmproto.ListMessagesResponse{
				Messages: []*gmproto.Message{
					{MessageID: "m-0", ConversationID: "conv-1", Timestamp: now.Add(-30 * time.Second).UnixMicro(), MessageInfo: []*gmproto.MessageInfo{{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "zero"}}}}},
					{MessageID: "m-2", ConversationID: "conv-1", Timestamp: now.Add(-2 * time.Minute).UnixMicro(), MessageInfo: []*gmproto.MessageInfo{{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "two"}}}}},
				},
				Cursor: &gmproto.Cursor{LastItemID: "cursor-next"},
			}, nil
		}
		if cur.GetLastItemID() == "cursor-next" {
			return &gmproto.ListMessagesResponse{
				Messages: []*gmproto.Message{
					{MessageID: "m-3", ConversationID: "conv-1", Timestamp: now.Add(-3 * time.Minute).UnixMicro(), MessageInfo: []*gmproto.MessageInfo{{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "three"}}}}},
				},
			}, nil
		}
		return &gmproto.ListMessagesResponse{}, nil
	}
	msgs3, _, cur3, err := sess.Sync(context.Background(), cur2, nil, 3, syncModeDefault)
	if err != nil {
		t.Fatalf("Sync 3 failed: %v", err)
	}
	if len(msgs3) != 3 || msgs3[0].MessageID != "m-3" || msgs3[1].MessageID != "m-2" || msgs3[2].MessageID != "m-0" {
		t.Fatalf("msgs3 = %+v, want [m-3, m-2, m-0] with no m-1 duplicate or skipped new/tail message", msgs3)
	}
	if len(cur3.MessagePageSkipIDs) != 0 {
		t.Fatalf("cur3.MessagePageSkipIDs = %v, want empty after finishing page", cur3.MessagePageSkipIDs)
	}

	// 3. Stuck cursor (server returns the same cursor twice) must advance out instead of looping 20 times.
	stuckCalls := 0
	fake.fetchFn = func(_ string, _ int64, cur *gmproto.Cursor) (*gmproto.ListMessagesResponse, error) {
		stuckCalls++
		return &gmproto.ListMessagesResponse{
			Messages: fake.messages["conv-1"],
			Cursor:   &gmproto.Cursor{LastItemID: "stuck-id"},
		}, nil
	}
	_, _, _, err = sess.Sync(context.Background(), syncCursor{}, nil, 50, syncModeDefault)
	if err != nil {
		t.Fatalf("stuck cursor Sync failed: %v", err)
	}
	if stuckCalls > 2 {
		t.Fatalf("stuck cursor caused %d FetchMessages calls, want <= 2", stuckCalls)
	}
}

type barrierGMClient struct {
	fakeGMSyncClient
	onList  func(ctx context.Context, req *gmproto.ListConversationsRequest) (*gmproto.ListConversationsResponse, error)
	onGet   func(ctx context.Context, id string) (*gmproto.Conversation, error)
	onFetch func(ctx context.Context, id string, count int64, cursor *gmproto.Cursor) (*gmproto.ListMessagesResponse, error)
}

func (b *barrierGMClient) ListConversations(ctx context.Context, req *gmproto.ListConversationsRequest) (*gmproto.ListConversationsResponse, error) {
	if b.onList != nil {
		return b.onList(ctx, req)
	}
	return b.fakeGMSyncClient.ListConversations(ctx, req)
}

func (b *barrierGMClient) GetConversation(ctx context.Context, id string) (*gmproto.Conversation, error) {
	if b.onGet != nil {
		return b.onGet(ctx, id)
	}
	return b.fakeGMSyncClient.GetConversation(ctx, id)
}

func (b *barrierGMClient) FetchMessages(ctx context.Context, id string, count int64, cursor *gmproto.Cursor) (*gmproto.ListMessagesResponse, error) {
	if b.onFetch != nil {
		return b.onFetch(ctx, id, count, cursor)
	}
	return b.fakeGMSyncClient.FetchMessages(ctx, id, count, cursor)
}

func TestFetchThreadMessagesParallelizesMetadataAndMessagesOnCacheMiss(t *testing.T) {
	now := time.Now().UTC()
	getStarted := make(chan struct{})
	fetchStarted := make(chan struct{})
	release := make(chan struct{})

	client := &barrierGMClient{
		onGet: func(ctx context.Context, id string) (*gmproto.Conversation, error) {
			close(getStarted)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &gmproto.Conversation{
				ConversationID:       id,
				Name:                 "Parallel Friend",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.UnixMicro(),
			}, nil
		},
		onFetch: func(ctx context.Context, id string, _ int64, _ *gmproto.Cursor) (*gmproto.ListMessagesResponse, error) {
			close(fetchStarted)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &gmproto.ListMessagesResponse{
				Messages: []*gmproto.Message{{
					MessageID:      "m-par-1",
					ConversationID: id,
					Timestamp:      now.UnixMicro(),
					MessageInfo: []*gmproto.MessageInfo{{
						Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Parallel"}},
					}},
				}},
			}, nil
		},
	}

	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	done := make(chan error, 1)
	var msgs []rawMessage
	var thread *conversationThread
	go func() {
		var err error
		msgs, thread, _, _, err = sess.FetchThreadMessages(ctx, "conv-par", "", 50)
		done <- err
	}()

	// Both RPCs must enter concurrently before either finishes.
	select {
	case <-getStarted:
	case <-ctx.Done():
		t.Fatal("GetConversation did not start")
	}
	select {
	case <-fetchStarted:
	case <-ctx.Done():
		t.Fatal("FetchMessages did not run concurrently with GetConversation")
	}
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("FetchThreadMessages failed: %v", err)
	}
	if len(msgs) != 1 || msgs[0].MessageID != "m-par-1" || thread == nil || thread.ThreadName != "Parallel Friend" {
		t.Fatalf("unexpected result: msgs=%+v thread=%+v", msgs, thread)
	}
}

func TestFetchThreadMessagesDoesNotBlockBehindLiveSync(t *testing.T) {
	now := time.Now().UTC()
	syncInFlight := make(chan struct{})
	releaseSync := make(chan struct{})

	client := &barrierGMClient{
		onList: func(ctx context.Context, _ *gmproto.ListConversationsRequest) (*gmproto.ListConversationsResponse, error) {
			close(syncInFlight)
			select {
			case <-releaseSync:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &gmproto.ListConversationsResponse{
				Conversations: []*gmproto.Conversation{{
					ConversationID:       "conv-bg",
					Name:                 "Background",
					Status:               gmproto.ConversationStatus_ACTIVE,
					LastMessageTimestamp: now.UnixMicro(),
				}},
			}, nil
		},
		onGet: func(_ context.Context, id string) (*gmproto.Conversation, error) {
			return &gmproto.Conversation{
				ConversationID:       id,
				Name:                 "Tapped Thread",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.UnixMicro(),
			}, nil
		},
		onFetch: func(_ context.Context, id string, _ int64, _ *gmproto.Cursor) (*gmproto.ListMessagesResponse, error) {
			return &gmproto.ListMessagesResponse{
				Messages: []*gmproto.Message{{
					MessageID:      "m-tap-1",
					ConversationID: id,
					Timestamp:      now.UnixMicro(),
					MessageInfo: []*gmproto.MessageInfo{{
						Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Instant tap"}},
					}},
				}},
			}, nil
		},
	}

	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	syncDone := make(chan error, 1)
	go func() {
		_, _, _, err := sess.Sync(ctx, syncCursor{Version: cursorVersion, Phase: cursorPhaseLive}, nil, 100, syncModeLive)
		syncDone <- err
	}()

	<-syncInFlight
	// FetchThreadMessages must complete while Sync is still blocked in ListConversations.
	msgs, _, _, _, err := sess.FetchThreadMessages(ctx, "conv-tap", "", 50)
	if err != nil {
		t.Fatalf("FetchThreadMessages blocked or failed while Sync in flight: %v", err)
	}
	if len(msgs) != 1 || msgs[0].MessageID != "m-tap-1" {
		t.Fatalf("msgs = %+v, want m-tap-1", msgs)
	}
	close(releaseSync)
	if err := <-syncDone; err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
}

func TestWarmCatalogSyncParallelizesInboxAndArchiveWithInboxPrecedence(t *testing.T) {
	now := time.Now().UTC()
	inboxStarted := make(chan struct{}, 2)
	archiveStarted := make(chan struct{}, 2)
	releaseWarm := make(chan struct{})
	var callNum int
	var mu sync.Mutex

	client := &barrierGMClient{
		onList: func(ctx context.Context, req *gmproto.ListConversationsRequest) (*gmproto.ListConversationsResponse, error) {
			mu.Lock()
			callNum++
			n := callNum
			mu.Unlock()
			// Calls 1-2 are the initial cold pass; calls 3-4 are the warm parallel pass.
			if n > 2 {
				if req.GetFolder() == gmproto.ListConversationsRequest_INBOX {
					inboxStarted <- struct{}{}
				} else {
					archiveStarted <- struct{}{}
				}
				select {
				case <-releaseWarm:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			if req.GetFolder() == gmproto.ListConversationsRequest_INBOX {
				return &gmproto.ListConversationsResponse{
					Conversations: []*gmproto.Conversation{{
						ConversationID:       "conv-dup",
						Name:                 "Inbox Version",
						Status:               gmproto.ConversationStatus_ACTIVE,
						LastMessageTimestamp: now.UnixMicro(),
					}},
				}, nil
			}
			return &gmproto.ListConversationsResponse{
				Conversations: []*gmproto.Conversation{
					{
						ConversationID:       "conv-dup",
						Name:                 "Stale Archive Copy",
						Status:               gmproto.ConversationStatus_ARCHIVED,
						LastMessageTimestamp: now.Add(-time.Hour).UnixMicro(),
					},
					{
						ConversationID:       "conv-arch-only",
						Name:                 "Archived Only",
						Status:               gmproto.ConversationStatus_ARCHIVED,
						LastMessageTimestamp: now.Add(-2 * time.Hour).UnixMicro(),
					},
				},
			}, nil
		},
	}

	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Cold pass initializes listedOnce sequentially.
	if _, _, _, err := sess.Sync(ctx, syncCursor{}, nil, 50, syncModeCatalog); err != nil {
		t.Fatalf("cold catalog sync failed: %v", err)
	}

	// Warm pass must issue INBOX and ARCHIVE concurrently while preserving INBOX precedence.
	done := make(chan []conversationThread, 1)
	errCh := make(chan error, 1)
	go func() {
		_, threads, _, err := sess.Sync(ctx, syncCursor{}, nil, 50, syncModeCatalog)
		if err != nil {
			errCh <- err
			return
		}
		done <- threads
	}()

	select {
	case <-inboxStarted:
	case <-ctx.Done():
		t.Fatal("warm INBOX ListConversations did not start")
	}
	select {
	case <-archiveStarted:
	case <-ctx.Done():
		t.Fatal("warm ARCHIVE ListConversations did not run concurrently with INBOX")
	}
	close(releaseWarm)

	select {
	case err := <-errCh:
		t.Fatalf("warm catalog sync failed: %v", err)
	case threads := <-done:
		if len(threads) != 2 {
			t.Fatalf("threads = %d, want 2", len(threads))
		}
		if threads[0].ThreadID != "conv-dup" || threads[0].Archived || threads[0].ThreadName != "Inbox Version" {
			t.Fatalf("INBOX precedence lost: threads[0]=%+v", threads[0])
		}
		if threads[1].ThreadID != "conv-arch-only" || !threads[1].Archived {
			t.Fatalf("archived thread missing: threads[1]=%+v", threads[1])
		}
	}
}

func TestLiveSyncYieldsToInteractiveThreadFetchWithoutSkippingThreads(t *testing.T) {
	now := time.Now().UTC()
	var liveFetches atomic.Int32
	fetch1Started := make(chan struct{})
	releaseFetch1 := make(chan struct{})
	tapStarted := make(chan struct{})
	releaseTap := make(chan struct{})

	client := &barrierGMClient{
		onList: func(_ context.Context, _ *gmproto.ListConversationsRequest) (*gmproto.ListConversationsResponse, error) {
			return &gmproto.ListConversationsResponse{
				Conversations: []*gmproto.Conversation{
					{
						ConversationID:       "conv-1",
						Name:                 "First",
						Status:               gmproto.ConversationStatus_ACTIVE,
						LastMessageTimestamp: now.Add(-2 * time.Second).UnixMicro(),
					},
					{
						ConversationID:       "conv-2",
						Name:                 "Second",
						Status:               gmproto.ConversationStatus_ACTIVE,
						LastMessageTimestamp: now.Add(-1 * time.Second).UnixMicro(),
					},
				},
			}, nil
		},
		onGet: func(_ context.Context, id string) (*gmproto.Conversation, error) {
			return &gmproto.Conversation{
				ConversationID:       id,
				Name:                 "Tapped",
				Status:               gmproto.ConversationStatus_ACTIVE,
				LastMessageTimestamp: now.UnixMicro(),
			}, nil
		},
		onFetch: func(ctx context.Context, id string, _ int64, _ *gmproto.Cursor) (*gmproto.ListMessagesResponse, error) {
			if id == "conv-tap" {
				close(tapStarted)
				select {
				case <-releaseTap:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return &gmproto.ListMessagesResponse{
					Messages: []*gmproto.Message{{
						MessageID:      "m-tap",
						ConversationID: id,
						Timestamp:      now.UnixMicro(),
						MessageInfo: []*gmproto.MessageInfo{{
							Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Tapped"}},
						}},
					}},
				}, nil
			}
			liveFetches.Add(1)
			if id == "conv-1" {
				close(fetch1Started)
				select {
				case <-releaseFetch1:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &gmproto.ListMessagesResponse{
				Messages: []*gmproto.Message{{
					MessageID:      "m-" + id,
					ConversationID: id,
					Timestamp:      now.UnixMicro(),
					MessageInfo: []*gmproto.MessageInfo{{
						Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: id}},
					}},
				}},
			}, nil
		},
	}

	sess := &libGMSession{client: client, logger: zerolog.Nop()}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	type syncRes struct {
		msgs []rawMessage
		cur  syncCursor
		err  error
	}
	syncCh := make(chan syncRes, 1)
	go func() {
		msgs, _, cur, err := sess.Sync(ctx, syncCursor{Version: cursorVersion, Phase: cursorPhaseLive}, nil, 100, syncModeLive)
		syncCh <- syncRes{msgs: msgs, cur: cur, err: err}
	}()

	<-fetch1Started
	tapErr := make(chan error, 1)
	go func() {
		_, _, _, _, err := sess.FetchThreadMessages(ctx, "conv-tap", "", 50)
		tapErr <- err
	}()
	<-tapStarted
	close(releaseFetch1)

	res := <-syncCh
	close(releaseTap)
	if err := <-tapErr; err != nil {
		t.Fatalf("FetchThreadMessages failed: %v", err)
	}
	if res.err != nil {
		t.Fatalf("live Sync failed: %v", res.err)
	}
	if got := liveFetches.Load(); got != 1 {
		t.Fatalf("live Sync fetched %d conversations while tap was active, want 1", got)
	}
	if len(res.cur.ConversationIDs) != 1 || res.cur.ConversationIDs[0] != "conv-2" {
		t.Fatalf("yielded cursor did not preserve remaining conversation conv-2: %+v", res.cur)
	}
}
