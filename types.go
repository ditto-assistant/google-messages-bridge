package main

import (
	"context"
	"time"
)

type credentials map[string]any

type attachment struct {
	Type                   string `json:"type"`
	Name                   string `json:"name,omitempty"`
	URL                    string `json:"url,omitempty"`
	ContentType            string `json:"contentType,omitempty"`
	Size                   int64  `json:"size,omitempty"`
	Width                  int    `json:"width,omitempty"`
	Height                 int    `json:"height,omitempty"`
	MediaID                string `json:"mediaId,omitempty"`
	DecryptionKey          string `json:"decryptionKey,omitempty"`
	ThumbnailMediaID       string `json:"thumbnailMediaId,omitempty"`
	ThumbnailDecryptionKey string `json:"thumbnailDecryptionKey,omitempty"`
	InlineData             string `json:"inlineData,omitempty"`
}

type sendAttachment struct {
	Name        string `json:"name"`
	ContentType string `json:"contentType,omitempty"`
	Data        string `json:"data"`
	rawBytes    []byte
}

type rawMessage struct {
	Timestamp        time.Time    `json:"timestamp"`
	ThreadID         string       `json:"threadId"`
	ThreadName       string       `json:"threadName"`
	ThreadKind       string       `json:"threadKind"`
	SenderID         string       `json:"senderId"`
	SenderName       string       `json:"senderName"`
	Text             string       `json:"text"`
	MessageID        string       `json:"messageId"`
	ReplyToMessageID string       `json:"replyToMessageId,omitempty"`
	Attachments      []attachment `json:"attachments,omitempty"`
	IsFromSelf       bool         `json:"isFromSelf"`
	ThreadArchived   bool         `json:"threadArchived,omitempty"`
}

// conversationThread is the lightweight conversation catalog returned beside
// bounded history pages. Listing a thread must not depend on how much message
// history happened to fit in the current sync batch.
type conversationThread struct {
	LastMessageAt       time.Time `json:"lastMessageAt"`
	ThreadID            string    `json:"threadId"`
	ThreadName          string    `json:"threadName"`
	ThreadKind          string    `json:"threadKind"`
	Archived            bool      `json:"archived"`
	authoritativeStatus bool
}

type pairingMethod string

const (
	pairingMethodQR     pairingMethod = "qr"
	pairingMethodGoogle pairingMethod = "google"
)

type pairingChallenge struct {
	Kind   string
	Prompt string
}

type pairing interface {
	Challenge() pairingChallenge
	Wait(context.Context) (session, displayName string, err error)
	Close()
}

const (
	syncModeDefault = ""
	syncModeCatalog = "catalog"
	syncModeLive    = "live"
)

type bridgeSession interface {
	Sync(context.Context, syncCursor, *time.Time, int, string) ([]rawMessage, []conversationThread, syncCursor, error)
	FetchThreadMessages(context.Context, string, string, int) ([]rawMessage, *conversationThread, string, bool, error)
	Send(context.Context, string, string, []sendAttachment) (rawMessage, error)
	DownloadMedia(context.Context, string, []byte) ([]byte, error)
	Close()
}

// sessionRefresher is an optional bridgeSession capability: the session can
// report an updated opaque session string after Google rotated its cookies
// (the bridge-side port of mautrix/gmessages PR #219). The caller persists
// the refreshed blob in place of the one it presented; sessions that cannot
// detect rotation simply do not implement it.
type sessionRefresher interface {
	RefreshedSession() (string, bool)
}

type protocol interface {
	StartPairing(context.Context, pairingMethod, map[string]string) (pairing, error)
	OpenSession(context.Context, string) (bridgeSession, error)
}
