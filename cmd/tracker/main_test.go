package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"clicktracker/internal/click"
	"clicktracker/internal/config"
)

var errCloseFailed = errors.New("close failed")

func TestNewRecorder_WithoutBrokerWritesClicksToTheEventLog(t *testing.T) {
	eventCore, eventLogs := observer.New(zap.InfoLevel)
	recorder, closeRecorder := newRecorder(zap.NewNop(), zap.New(eventCore), config.TrackerConfig{})

	require.NoError(t, recorder.Record(t.Context(), click.Click{ID: "id-1", AccountID: "a1"}))

	require.NoError(t, closeRecorder(t.Context()))
	require.Equal(t, 1, eventLogs.Len())
	assert.Equal(t, "click", eventLogs.All()[0].Message)
}

func TestFlushRecorder_ReportsSuccess(t *testing.T) {
	core, logs := observer.New(zap.ErrorLevel)
	var hasDeadline bool
	closeRecorder := func(ctx context.Context) error {
		_, hasDeadline = ctx.Deadline()
		return nil
	}

	isFlushed := flushRecorder(zap.New(core), closeRecorder, time.Second)

	assert.True(t, isFlushed)
	assert.True(t, hasDeadline, "the flush must be bounded by the shutdown timeout")
	assert.Zero(t, logs.Len())
}

func TestFlushRecorder_ReportsLostClicks(t *testing.T) {
	core, logs := observer.New(zap.ErrorLevel)

	isFlushed := flushRecorder(zap.New(core), func(context.Context) error { return errCloseFailed }, time.Second)

	assert.False(t, isFlushed)
	require.Equal(t, 1, logs.Len())
	assert.Equal(t, "flush clicks", logs.All()[0].Message)
}
