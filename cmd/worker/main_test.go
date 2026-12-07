package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const (
	testShutdownTimeout = 200 * time.Millisecond
	testWaitTimeout     = 2 * time.Second
	testTickDelay       = 5 * time.Millisecond
)

func TestShutdownDeadline_StaysOpenWhileTheWorkerRuns(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	hardContext, release := shutdownDeadline(ctx, zap.NewNop(), testShutdownTimeout)
	defer release()

	assert.NoError(t, hardContext.Err())
}

func TestShutdownDeadline_EndsOnlyAfterTheTimeoutOnceTheSignalArrives(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	ctx, cancel := context.WithCancel(t.Context())
	hardContext, release := shutdownDeadline(ctx, zap.New(core), testShutdownTimeout)
	defer release()

	cancel()

	require.Eventually(t, func() bool { return logs.Len() == 1 }, testWaitTimeout, testTickDelay)
	assert.NoError(t, hardContext.Err(), "the batch in hand must get the whole timeout")
	require.Eventually(t, func() bool { return hardContext.Err() != nil }, testWaitTimeout, testTickDelay)
	assert.Equal(t, "shutdown started", logs.All()[0].Message)
}

func TestShutdownDeadline_ReleaseEndsTheHardContext(t *testing.T) {
	hardContext, release := shutdownDeadline(t.Context(), zap.NewNop(), testShutdownTimeout)

	release()

	require.ErrorIs(t, hardContext.Err(), context.Canceled)
}
