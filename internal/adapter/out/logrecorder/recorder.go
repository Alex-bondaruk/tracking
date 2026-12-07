// Package logrecorder records clicks as log lines; a development stand-in for the real queue.
package logrecorder

import (
	"context"

	"go.uber.org/zap"

	"clicktracker/internal/click"
)

// Recorder writes every click as one Info log line.
type Recorder struct {
	logger *zap.Logger
}

var _ click.Recorder = (*Recorder)(nil)

// New returns a Recorder; the logger must not sample, or click lines get dropped silently.
func New(logger *zap.Logger) *Recorder {
	return &Recorder{logger: logger}
}

// Record implements click.Recorder.
func (recorder *Recorder) Record(_ context.Context, event click.Click) error {
	recorder.logger.Info("click",
		zap.String("event_id", event.ID),
		zap.Time("occurred_at", event.OccurredAt),
		zap.String("account_id", event.AccountID),
		zap.String("contact_id", event.ContactID),
		zap.String("channel", event.Channel),
		zap.String("message_id", event.MessageID),
		zap.String("target_url", event.TargetURL),
		zap.String("target_host", event.TargetHost),
		zap.String("user_agent", event.UserAgent),
		zap.String("referer", event.Referer),
	)

	return nil
}
