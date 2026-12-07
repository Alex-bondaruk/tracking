// Package click defines the click fact and the ports used to record and store it.
package click

import (
	"context"
	"time"
)

// ChannelUnknown is the channel of a click whose link carries no channel.
const ChannelUnknown = "unknown"

// MessageType is the queue message type carrying a Click; the producer and the consumer must agree on it.
const MessageType = "click.v1"

// Click is an immutable fact: a contact followed a tracking link.
type Click struct {
	ID         string    `json:"event_id"`
	OccurredAt time.Time `json:"occurred_at"`
	AccountID  string    `json:"account_id"`
	ContactID  string    `json:"contact_id"`
	Channel    string    `json:"channel"`
	MessageID  string    `json:"message_id"`
	TargetURL  string    `json:"target_url"`
	TargetHost string    `json:"target_host"`
	UserAgent  string    `json:"user_agent"`
	Referer    string    `json:"referer"`
}

// Recorder stores a click; it must return quickly so the redirect never waits.
type Recorder interface {
	Record(ctx context.Context, event Click) error
}

// Store persists clicks in batches; saving the same click again must not create a second record.
type Store interface {
	Save(ctx context.Context, events []Click) error
}
