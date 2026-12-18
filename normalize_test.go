package main

import (
	"testing"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func TestNormalizeMessage(t *testing.T) {
	timestamp := time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)
	message := &gmproto.Message{
		MessageID: "message-1", ConversationID: "thread-1", Timestamp: timestamp.UnixMicro(),
		MessageInfo:       []*gmproto.MessageInfo{{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "Hello"}}}},
		SenderParticipant: &gmproto.Participant{FullName: "Ada", ID: &gmproto.SmallInfo{Number: "+15551234567"}},
	}
	conversation := &gmproto.Conversation{ConversationID: "thread-1", Name: "Ada", IsGroupChat: false}
	got, ok := normalizeMessage(message, conversation, false)
	if !ok {
		t.Fatal("normalizeMessage() rejected a valid message")
	}
	if got.Text != "Hello" || got.SenderName != "Ada" || got.SenderID != "+15551234567" || got.ThreadKind != "dm" || got.ThreadArchived || !got.Timestamp.Equal(timestamp) {
		t.Fatalf("normalizeMessage() = %#v", got)
	}
}

func TestNormalizeConversationCatalogIncludesOldThreads(t *testing.T) {
	conversation := &gmproto.Conversation{
		ConversationID:       "conversation-1",
		Name:                 "Family",
		IsGroupChat:          true,
		LastMessageTimestamp: time.Date(2024, time.January, 2, 3, 4, 5, 0, time.UTC).UnixMicro(),
	}

	thread, ok := normalizeConversation(conversation, false)
	if !ok {
		t.Fatal("expected conversation to be included")
	}
	if thread.ThreadID != "conversation-1" || thread.ThreadName != "Family" || thread.ThreadKind != "group" || thread.Archived {
		t.Fatalf("thread = %#v", thread)
	}
	if !thread.LastMessageAt.Equal(time.Date(2024, time.January, 2, 3, 4, 5, 0, time.UTC)) {
		t.Fatalf("last message = %s", thread.LastMessageAt)
	}
}

func TestNormalizeConversationCatalogRejectsMissingIdentity(t *testing.T) {
	if _, ok := normalizeConversation(&gmproto.Conversation{}, false); ok {
		t.Fatal("expected empty conversation to be rejected")
	}
}

func TestNormalizeConversationCatalogKeepsThreadWithoutTimestamp(t *testing.T) {
	thread, ok := normalizeConversation(&gmproto.Conversation{
		ConversationID: "conversation-old",
		Name:           "Archived friend",
	}, true)
	if !ok {
		t.Fatal("expected identified conversation without timestamp to be included")
	}
	if !thread.Archived {
		t.Fatalf("expected archived flag to be preserved: %#v", thread)
	}
	if !thread.LastMessageAt.Equal(time.Unix(0, 0).UTC()) {
		t.Fatalf("last message = %s, want epoch fallback", thread.LastMessageAt)
	}
}

func TestNormalizeConversationDropsSpamBlockedAndDeletedFolders(t *testing.T) {
	for _, status := range []gmproto.ConversationStatus{
		gmproto.ConversationStatus_SPAM_FOLDER,
		gmproto.ConversationStatus_BLOCKED_FOLDER,
		gmproto.ConversationStatus_CROSS_COUNTRY_FOLDER,
		gmproto.ConversationStatus_DELETED,
	} {
		conv := &gmproto.Conversation{ConversationID: "spam-1", Name: "Spam", Status: status}
		if !isSpamOrDeletedConversation(conv) {
			t.Fatalf("expected status %s to be treated as spam/deleted", status)
		}
		if _, ok := normalizeConversation(conv, false); ok {
			t.Fatalf("expected status %s conversation to be dropped", status)
		}
	}
}

func TestIsArchivedConversationDetectsArchiveFolderAndStatus(t *testing.T) {
	active := &gmproto.Conversation{ConversationID: "c1", Status: gmproto.ConversationStatus_ACTIVE}
	if isArchivedConversation(active, gmproto.ListConversationsRequest_INBOX) {
		t.Fatal("active inbox conversation should not be archived")
	}
	if !isArchivedConversation(active, gmproto.ListConversationsRequest_ARCHIVE) {
		t.Fatal("conversation listed in ARCHIVE folder should be archived")
	}
	for _, status := range []gmproto.ConversationStatus{
		gmproto.ConversationStatus_ARCHIVED,
		gmproto.ConversationStatus_KEEP_ARCHIVED,
	} {
		conv := &gmproto.Conversation{ConversationID: "c2", Status: status}
		if !isArchivedConversation(conv, gmproto.ListConversationsRequest_INBOX) {
			t.Fatalf("conversation with status %s should be archived", status)
		}
	}
}

func TestNormalizeAttachmentOnlyMessage(t *testing.T) {
	subject := "Weekend photos"
	message := &gmproto.Message{
		MessageID: "message-2", ConversationID: "thread-2", Timestamp: time.Now().UnixMicro(),
		Subject:      &subject,
		ReplyMessage: &gmproto.ReplyMessage{MessageID: "parent-1"},
		MessageInfo: []*gmproto.MessageInfo{
			{Data: &gmproto.MessageInfo_MediaContent{MediaContent: &gmproto.MediaContent{
				Format:        gmproto.MediaFormats_IMAGE_JPEG,
				MediaID:       "media-abc",
				MediaName:     "photo.jpg",
				Size:          12345,
				Dimensions:    &gmproto.Dimensions{Width: 1200, Height: 800},
				DecryptionKey: []byte("0123456789abcdef0123456789abcdef"),
				MimeType:      "image/jpeg",
			}}},
			{Data: &gmproto.MessageInfo_LocationContent{LocationContent: &gmproto.LocationContent{
				MessageContent: &gmproto.MessageContent{Content: "123 Main St"},
				MediaContent: &gmproto.MediaContent{
					Format:    gmproto.MediaFormats_IMAGE_PNG,
					MediaData: []byte("inline-map"),
				},
			}}},
		},
	}
	got, ok := normalizeMessage(message, &gmproto.Conversation{ConversationID: "thread-2", IsGroupChat: true}, true)
	if !ok || len(got.Attachments) != 2 || got.Attachments[0].Type != "image" || got.ThreadKind != "group" || !got.ThreadArchived {
		t.Fatalf("normalizeMessage() = %#v, %v", got, ok)
	}
	if got.Text != "Weekend photos\n123 Main St" {
		t.Fatalf("Text = %q", got.Text)
	}
	if got.ReplyToMessageID != "parent-1" {
		t.Fatalf("ReplyToMessageID = %q", got.ReplyToMessageID)
	}
	first := got.Attachments[0]
	if first.MediaID != "media-abc" || first.DecryptionKey == "" || first.ContentType != "image/jpeg" || first.Size != 12345 || first.Width != 1200 || first.Height != 800 {
		t.Fatalf("first attachment = %#v", first)
	}
	second := got.Attachments[1]
	if second.Type != "image" || second.ContentType != "image/png" || second.InlineData == "" {
		t.Fatalf("second attachment = %#v", second)
	}

	repeated := &gmproto.Message{
		MessageID:      "message-rep",
		ConversationID: "thread-2",
		Timestamp:      time.Now().UnixMicro(),
		MessageInfo: []*gmproto.MessageInfo{
			{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "A"}}},
			{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "B"}}},
			{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: "A"}}},
		},
	}
	repGot, ok := normalizeMessage(repeated, &gmproto.Conversation{ConversationID: "thread-2"}, false)
	if !ok || repGot.Text != "A\nB\nA" {
		t.Fatalf("repeated parts = %q (ok=%v), want A\\nB\\nA", repGot.Text, ok)
	}
}

func TestMarkedUnreadIsNotAMessageTimestamp(t *testing.T) {
	thread, ok := normalizeConversation(&gmproto.Conversation{
		ConversationID:        "thread",
		MarkedUnreadTimestamp: 1700000000000000,
	}, false)
	if !ok || !thread.LastMessageAt.Equal(time.Unix(0, 0)) {
		t.Fatalf("unexpected last message time %v (ok=%v)", thread.LastMessageAt, ok)
	}
}
