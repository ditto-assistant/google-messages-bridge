package main

import (
	"encoding/base64"
	"strings"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

const maxInlineMediaBytes = 2 << 20

func isSpamOrDeletedConversation(conversation *gmproto.Conversation) bool {
	if conversation == nil {
		return true
	}
	switch conversation.GetStatus() {
	case gmproto.ConversationStatus_DELETED,
		gmproto.ConversationStatus_SPAM_FOLDER,
		gmproto.ConversationStatus_BLOCKED_FOLDER,
		// Google Messages routes suspected cross-country/international spoofing
		// into CROSS_COUNTRY_FOLDER alongside spam/blocked; filter it out here
		// and report dropped counts in the catalog sync log for visibility.
		gmproto.ConversationStatus_CROSS_COUNTRY_FOLDER:
		return true
	default:
		return false
	}
}

func isArchivedConversation(conversation *gmproto.Conversation, folder gmproto.ListConversationsRequest_Folder) bool {
	if folder == gmproto.ListConversationsRequest_ARCHIVE {
		return true
	}
	if conversation == nil {
		return false
	}
	switch conversation.GetStatus() {
	case gmproto.ConversationStatus_ARCHIVED, gmproto.ConversationStatus_KEEP_ARCHIVED:
		return true
	default:
		return false
	}
}

func normalizeConversation(conversation *gmproto.Conversation, archived bool) (conversationThread, bool) {
	if conversation == nil || strings.TrimSpace(conversation.GetConversationID()) == "" || isSpamOrDeletedConversation(conversation) {
		return conversationThread{}, false
	}
	lastMessageAt := time.Unix(0, 0).UTC()
	timestamp := conversation.GetLastMessageTimestamp()
	if timestamp <= 0 {
		timestamp = conversation.GetUnknownTimestamp()
	}
	if timestamp > 0 {
		lastMessageAt = time.UnixMicro(timestamp).UTC()
	}
	threadKind := "dm"
	if conversation.GetIsGroupChat() {
		threadKind = "group"
	}
	return conversationThread{
		LastMessageAt: lastMessageAt,
		ThreadID:      conversation.GetConversationID(),
		ThreadName:    threadName(conversation),
		ThreadKind:    threadKind,
		Archived:      archived,
	}, true
}

func normalizeMessage(message *gmproto.Message, conversation *gmproto.Conversation, archived bool) (rawMessage, bool) {
	if message == nil || strings.TrimSpace(message.GetMessageID()) == "" || strings.TrimSpace(message.GetConversationID()) == "" || message.GetTimestamp() <= 0 {
		return rawMessage{}, false
	}
	text := extractMessageBody(message)
	attachments := extractAttachments(message)
	if text == "" && len(attachments) == 0 {
		return rawMessage{}, false
	}
	fromSelf := messageIsFromSelf(message)
	senderName, senderID := senderInfo(message, conversation)
	if fromSelf {
		senderName = "You"
	}
	threadKind := "dm"
	if conversation.GetIsGroupChat() {
		threadKind = "group"
	}
	replyToID := ""
	if reply := message.GetReplyMessage(); reply != nil {
		replyToID = strings.TrimSpace(reply.GetMessageID())
	}
	return rawMessage{
		Timestamp:        time.UnixMicro(message.GetTimestamp()).UTC(),
		ThreadID:         message.GetConversationID(),
		ThreadName:       threadName(conversation),
		ThreadKind:       threadKind,
		SenderID:         senderID,
		SenderName:       senderName,
		Text:             text,
		MessageID:        message.GetMessageID(),
		ReplyToMessageID: replyToID,
		Attachments:      attachments,
		IsFromSelf:       fromSelf,
		ThreadArchived:   archived,
	}, true
}

func extractMessageBody(message *gmproto.Message) string {
	var parts []string
	seen := make(map[string]struct{})
	addPart := func(raw string) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return
		}
		if _, dup := seen[trimmed]; dup {
			return
		}
		seen[trimmed] = struct{}{}
		parts = append(parts, trimmed)
	}
	if subject := strings.TrimSpace(message.GetSubject()); subject != "" {
		addPart(subject)
	}
	for _, info := range message.GetMessageInfo() {
		if content := info.GetMessageContent(); content != nil {
			addPart(content.GetContent())
		}
		if loc := info.GetLocationContent(); loc != nil && loc.GetMessageContent() != nil {
			addPart(loc.GetMessageContent().GetContent())
		}
	}
	return strings.Join(parts, "\n")
}

func normalizeMediaContent(media *gmproto.MediaContent) (attachment, bool) {
	if media == nil {
		return attachment{}, false
	}
	mime := strings.ToLower(strings.TrimSpace(media.GetMimeType()))
	var formatInfo libgm.MediaType
	if media.GetFormat() != 0 {
		formatInfo = libgm.FormatToMediaType[media.GetFormat()]
	}
	if mime == "" && formatInfo.Format != "" {
		mime = strings.ToLower(strings.TrimSpace(formatInfo.Format))
	}
	kind := "file"
	switch {
	case strings.HasPrefix(mime, "image/"):
		kind = "image"
	case strings.HasPrefix(mime, "video/"):
		kind = "video"
	case strings.HasPrefix(mime, "audio/"):
		kind = "audio"
	case media.GetFormat() != 0:
		formatName := media.GetFormat().String()
		switch {
		case strings.HasPrefix(formatName, "IMAGE_"):
			kind = "image"
		case strings.HasPrefix(formatName, "VIDEO_"):
			kind = "video"
		case strings.HasPrefix(formatName, "AUDIO_"):
			kind = "audio"
		}
	}
	name := strings.TrimSpace(media.GetMediaName())
	if name == "" {
		if formatInfo.Extension != "" {
			name = kind + "." + formatInfo.Extension
		} else {
			name = "Attachment"
		}
	}
	att := attachment{
		Type:        kind,
		Name:        name,
		ContentType: mime,
		Size:        media.GetSize(),
		MediaID:     strings.TrimSpace(media.GetMediaID()),
	}
	if dims := media.GetDimensions(); dims != nil {
		if dims.GetWidth() > 0 {
			att.Width = int(dims.GetWidth())
		}
		if dims.GetHeight() > 0 {
			att.Height = int(dims.GetHeight())
		}
	}
	if key := media.GetDecryptionKey(); len(key) > 0 {
		att.DecryptionKey = base64.StdEncoding.EncodeToString(key)
	}
	if thumbID := strings.TrimSpace(media.GetThumbnailMediaID()); thumbID != "" {
		att.ThumbnailMediaID = thumbID
		if thumbKey := media.GetThumbnailDecryptionKey(); len(thumbKey) > 0 {
			att.ThumbnailDecryptionKey = base64.StdEncoding.EncodeToString(thumbKey)
		}
	}
	if data := media.GetMediaData(); len(data) > 0 && len(data) <= maxInlineMediaBytes {
		att.InlineData = base64.StdEncoding.EncodeToString(data)
	}
	return att, true
}

func extractAttachments(message *gmproto.Message) []attachment {
	var attachments []attachment
	for _, info := range message.GetMessageInfo() {
		if media := info.GetMediaContent(); media != nil {
			if att, ok := normalizeMediaContent(media); ok {
				attachments = append(attachments, att)
			}
		}
		if loc := info.GetLocationContent(); loc != nil && loc.GetMediaContent() != nil {
			if att, ok := normalizeMediaContent(loc.GetMediaContent()); ok {
				attachments = append(attachments, att)
			}
		}
	}
	return attachments
}

func senderInfo(message *gmproto.Message, conversation *gmproto.Conversation) (name, id string) {
	if sender := message.GetSenderParticipant(); sender != nil {
		name = firstNonEmpty(sender.GetFullName(), sender.GetFirstName())
		if participantID := sender.GetID(); participantID != nil {
			id = participantID.GetNumber()
		}
		id = firstNonEmpty(id, sender.GetFormattedNumber(), message.GetParticipantID())
	}
	if id == "" {
		id = message.GetParticipantID()
	}
	if name == "" {
		for _, participant := range conversation.GetParticipants() {
			participantNumber := participant.GetFormattedNumber()
			if participant.GetID() != nil {
				participantNumber = firstNonEmpty(participant.GetID().GetNumber(), participantNumber)
			}
			if id != "" && participantNumber == id {
				name = firstNonEmpty(participant.GetFullName(), participant.GetFirstName(), participantNumber)
				break
			}
		}
	}
	if name == "" {
		name = id
	}
	return name, id
}

func messageIsFromSelf(message *gmproto.Message) bool {
	if sender := message.GetSenderParticipant(); sender != nil && sender.GetIsMe() {
		return true
	}
	if status := message.GetMessageStatus(); status != nil {
		return strings.HasPrefix(status.GetStatus().String(), "OUTGOING")
	}
	return false
}

func selfParticipant(conversation *gmproto.Conversation) (string, *gmproto.SIMPayload) {
	for _, participant := range conversation.GetParticipants() {
		if !participant.GetIsMe() {
			continue
		}
		id := ""
		if participant.GetID() != nil {
			id = participant.GetID().GetNumber()
		}
		if participant.GetSimPayload() != nil {
			return id, participant.GetSimPayload()
		}
		if card := conversation.GetSimCard(); card != nil {
			return id, card.GetSIMData().GetSIMPayload()
		}
		return id, nil
	}
	if card := conversation.GetSimCard(); card != nil {
		return "", card.GetSIMData().GetSIMPayload()
	}
	return "", nil
}

func threadName(conversation *gmproto.Conversation) string {
	if name := strings.TrimSpace(conversation.GetName()); name != "" {
		return name
	}
	var names []string
	for _, participant := range conversation.GetParticipants() {
		if participant.GetIsMe() {
			continue
		}
		name := firstNonEmpty(participant.GetFullName(), participant.GetFirstName(), participant.GetFormattedNumber())
		if name == "" && participant.GetID() != nil {
			name = participant.GetID().GetNumber()
		}
		if name != "" {
			names = append(names, name)
		}
	}
	if len(names) > 0 {
		return strings.Join(names, ", ")
	}
	return conversation.GetConversationID()
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
