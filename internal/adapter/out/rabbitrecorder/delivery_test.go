package rabbitrecorder

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetry_PublishFailureIsRepeatedWithoutLossOrReordering(t *testing.T) {
	broker := &fakeBroker{publishErrors: []error{errBroker, errBroker}}
	options := testOptions()
	options.BatchSize = 3
	recorder := newTestRecorder(broker, options)

	for number := range 3 {
		require.NoError(t, recorder.Record(t.Context(), testEvent(number)))
	}

	require.NoError(t, recorder.Close(t.Context()))
	assert.Equal(t, []string{"id-0", "id-1", "id-2"}, messageIDs(broker.publishedMessages()))
	assert.GreaterOrEqual(t, broker.openCount(), 3, "each failure must trigger a reconnect")
}

func TestRetry_ConnectFailureIsRepeated(t *testing.T) {
	broker := &fakeBroker{openErrors: []error{errBroker, errBroker}}
	recorder := newTestRecorder(broker, testOptions())
	require.NoError(t, recorder.Record(t.Context(), testEvent(1)))

	require.NoError(t, recorder.Close(t.Context()))

	assert.Equal(t, []string{"id-1"}, messageIDs(broker.publishedMessages()))
}

func TestRetry_PauseGrowsBetweenAttempts(t *testing.T) {
	const minDelay = 20 * time.Millisecond
	broker := &fakeBroker{openErrors: []error{errBroker, errBroker, errBroker}}
	options := testOptions()
	options.RetryMinDelay = minDelay
	options.RetryMaxDelay = time.Second
	recorder := newTestRecorder(broker, options)
	require.NoError(t, recorder.Record(t.Context(), testEvent(1)))

	require.NoError(t, recorder.Close(t.Context()))

	times := broker.openTimes()
	require.Len(t, times, 4)
	assert.GreaterOrEqual(t, times[2].Sub(times[1]), 2*minDelay*9/10, "second pause must double the first")
	assert.GreaterOrEqual(t, times[3].Sub(times[2]), 4*minDelay*9/10, "third pause must double again")
}
