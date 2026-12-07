package logrecorder

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"clicktracker/internal/click"
)

func TestRecord_WritesAllFields(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	recorder := New(zap.New(core))
	occurredAt := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)

	err := recorder.Record(t.Context(), click.Click{
		ID:         "id-1",
		OccurredAt: occurredAt,
		AccountID:  "a1",
		ContactID:  "c2",
		Channel:    "email",
		MessageID:  "m-17",
		TargetURL:  "https://some-business.com/p",
		TargetHost: "some-business.com",
		UserAgent:  "Mozilla/5.0",
		Referer:    "https://mail.example.com/",
	})

	require.NoError(t, err)
	require.Equal(t, 1, logs.Len())
	entry := logs.All()[0]
	assert.Equal(t, "click", entry.Message)
	fields := entry.ContextMap()
	assert.Equal(t, "id-1", fields["event_id"])
	assert.Equal(t, occurredAt, fields["occurred_at"])
	assert.Equal(t, "a1", fields["account_id"])
	assert.Equal(t, "c2", fields["contact_id"])
	assert.Equal(t, "email", fields["channel"])
	assert.Equal(t, "m-17", fields["message_id"])
	assert.Equal(t, "https://some-business.com/p", fields["target_url"])
	assert.Equal(t, "some-business.com", fields["target_host"])
	assert.Equal(t, "Mozilla/5.0", fields["user_agent"])
	assert.Equal(t, "https://mail.example.com/", fields["referer"])
}
