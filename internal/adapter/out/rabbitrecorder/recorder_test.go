package rabbitrecorder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"clicktracker/internal/click"
)

const (
	waitTimeout = 5 * time.Second
	tickDelay   = time.Millisecond
)

var errBroker = errors.New("broker failure")

func TestRecord_PublishesEncodedEvent(t *testing.T) {
	broker := &fakeBroker{}
	recorder := newTestRecorder(broker, testOptions())
	event := testEvent(1)

	err := recorder.Record(t.Context(), event)

	require.NoError(t, err)
	require.NoError(t, recorder.Close(t.Context()))
	messages := broker.publishedMessages()
	require.Len(t, messages, 1)
	assert.Equal(t, event.ID, messages[0].ID)
	assert.Equal(t, "click.v1", messages[0].Type)
	assert.True(t, event.OccurredAt.Equal(messages[0].Timestamp))
	var decoded click.Click
	require.NoError(t, json.Unmarshal(messages[0].Body, &decoded))
	assert.Equal(t, event, decoded)
}

func TestRecord_ReturnsImmediatelyWhileBrokerIsDown(t *testing.T) {
	broker := &fakeBroker{openError: errBroker}
	recorder := newTestRecorder(broker, testOptions())
	defer func() { _ = recorder.Close(cancelledContext(t)) }()

	startedAt := time.Now()
	for number := range 50 {
		require.NoError(t, recorder.Record(t.Context(), testEvent(number)))
	}

	assert.Less(t, time.Since(startedAt), time.Second)
}

func TestRecord_FailsWhenBufferIsFull(t *testing.T) {
	broker := &fakeBroker{gate: make(chan struct{})}
	options := testOptions()
	options.BufferSize = 2
	options.BatchSize = 1
	recorder := newTestRecorder(broker, options)
	t.Cleanup(func() { broker.openGate(); _ = recorder.Close(t.Context()) })
	require.NoError(t, recorder.Record(t.Context(), testEvent(0)))
	require.Eventually(t, func() bool { return broker.publishAttempts() > 0 }, waitTimeout, tickDelay)

	require.NoError(t, recorder.Record(t.Context(), testEvent(1)))
	require.NoError(t, recorder.Record(t.Context(), testEvent(2)))
	err := recorder.Record(t.Context(), testEvent(3))

	require.ErrorIs(t, err, ErrBufferFull)
}

func TestRecord_AfterCloseReturnsErrClosed(t *testing.T) {
	recorder := newTestRecorder(&fakeBroker{}, testOptions())
	require.NoError(t, recorder.Close(t.Context()))

	err := recorder.Record(t.Context(), testEvent(1))

	require.ErrorIs(t, err, ErrClosed)
}

func TestRecord_ManyWritersLoseNothing(t *testing.T) {
	const writers, eventsPerWriter = 20, 100
	broker := &fakeBroker{}
	options := testOptions()
	options.BufferSize = writers * eventsPerWriter
	recorder := newTestRecorder(broker, options)

	var group sync.WaitGroup
	for writer := range writers {
		group.Add(1)
		go func() {
			defer group.Done()
			for number := range eventsPerWriter {
				assert.NoError(t, recorder.Record(t.Context(), testEvent(writer*eventsPerWriter+number)))
			}
		}()
	}
	group.Wait()

	require.NoError(t, recorder.Close(t.Context()))
	assert.Len(t, uniqueIDs(broker.publishedMessages()), writers*eventsPerWriter)
}

func TestBatching_FullBatchIsPublishedTogether(t *testing.T) {
	broker := &fakeBroker{}
	options := testOptions()
	options.BatchSize = 3
	options.FlushInterval = time.Minute
	recorder := newTestRecorder(broker, options)
	defer func() { _ = recorder.Close(t.Context()) }()

	for number := range 3 {
		require.NoError(t, recorder.Record(t.Context(), testEvent(number)))
	}

	require.Eventually(t, func() bool { return len(broker.publishedBatches()) == 1 }, waitTimeout, tickDelay)
	assert.Equal(t, []int{3}, broker.publishedBatches())
}

func TestBatching_PartialBatchIsPublishedAfterInterval(t *testing.T) {
	broker := &fakeBroker{}
	options := testOptions()
	options.BatchSize = 100
	options.FlushInterval = 10 * time.Millisecond
	recorder := newTestRecorder(broker, options)
	defer func() { _ = recorder.Close(t.Context()) }()

	require.NoError(t, recorder.Record(t.Context(), testEvent(1)))

	require.Eventually(t, func() bool { return len(broker.publishedBatches()) == 1 }, waitTimeout, tickDelay)
	assert.Equal(t, []int{1}, broker.publishedBatches())
}

func TestClose_FlushesBufferedEventsWithoutWaitingForInterval(t *testing.T) {
	broker := &fakeBroker{}
	options := testOptions()
	options.FlushInterval = time.Minute
	recorder := newTestRecorder(broker, options)
	for number := range 10 {
		require.NoError(t, recorder.Record(t.Context(), testEvent(number)))
	}

	startedAt := time.Now()
	err := recorder.Close(t.Context())

	require.NoError(t, err)
	assert.Less(t, time.Since(startedAt), 10*time.Second)
	assert.Len(t, broker.publishedMessages(), 10)
}

func TestClose_ReportsLostEventsWhenBrokerStaysDown(t *testing.T) {
	broker := &fakeBroker{openError: errBroker}
	options := testOptions()
	options.BatchSize = 3
	recorder := newTestRecorder(broker, options)
	for number := range 4 {
		require.NoError(t, recorder.Record(t.Context(), testEvent(number)))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	err := recorder.Close(ctx)

	require.ErrorIs(t, err, ErrNotFlushed)
	require.ErrorContains(t, err, "4 clicks lost")
	assert.Empty(t, broker.publishedMessages())
}

func TestClose_CanBeCalledTwice(t *testing.T) {
	recorder := newTestRecorder(&fakeBroker{}, testOptions())

	require.NoError(t, recorder.Close(t.Context()))
	require.NoError(t, recorder.Close(t.Context()))
}

func TestDefaultOptions(t *testing.T) {
	options := DefaultOptions(777)

	assert.Equal(t, Options{
		BufferSize:     777,
		BatchSize:      500,
		FlushInterval:  50 * time.Millisecond,
		PublishTimeout: 5 * time.Second,
		RetryMinDelay:  500 * time.Millisecond,
		RetryMaxDelay:  10 * time.Second,
	}, options)
}

type fakeBroker struct {
	mutex         sync.Mutex
	openError     error
	openErrors    []error
	publishErrors []error
	gate          chan struct{}
	opens         int
	openMoments   []time.Time
	attempts      int
	messages      []Message
	batches       []int
}

func (broker *fakeBroker) Open(context.Context) (Session, error) {
	broker.mutex.Lock()
	defer broker.mutex.Unlock()

	broker.opens++
	broker.openMoments = append(broker.openMoments, time.Now())
	if broker.openError != nil {
		return nil, broker.openError
	}
	if len(broker.openErrors) > 0 {
		err := broker.openErrors[0]
		broker.openErrors = broker.openErrors[1:]

		return nil, err
	}

	return &fakeSession{broker: broker}, nil
}

func (broker *fakeBroker) openGate() {
	broker.mutex.Lock()
	defer broker.mutex.Unlock()

	if broker.gate != nil {
		close(broker.gate)
		broker.gate = nil
	}
}

func (broker *fakeBroker) publishAttempts() int {
	broker.mutex.Lock()
	defer broker.mutex.Unlock()

	return broker.attempts
}

func (broker *fakeBroker) openCount() int {
	broker.mutex.Lock()
	defer broker.mutex.Unlock()

	return broker.opens
}

func (broker *fakeBroker) openTimes() []time.Time {
	broker.mutex.Lock()
	defer broker.mutex.Unlock()

	return append([]time.Time(nil), broker.openMoments...)
}

func (broker *fakeBroker) publishedMessages() []Message {
	broker.mutex.Lock()
	defer broker.mutex.Unlock()

	return append([]Message(nil), broker.messages...)
}

func (broker *fakeBroker) publishedBatches() []int {
	broker.mutex.Lock()
	defer broker.mutex.Unlock()

	return append([]int(nil), broker.batches...)
}

type fakeSession struct {
	broker *fakeBroker
}

func (session *fakeSession) PublishBatch(ctx context.Context, messages []Message) error {
	broker := session.broker

	broker.mutex.Lock()
	broker.attempts++
	gate := broker.gate
	broker.mutex.Unlock()

	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return fmt.Errorf("wait for gate: %w", ctx.Err())
		}
	}

	broker.mutex.Lock()
	defer broker.mutex.Unlock()

	if len(broker.publishErrors) > 0 {
		err := broker.publishErrors[0]
		broker.publishErrors = broker.publishErrors[1:]

		return err
	}

	broker.messages = append(broker.messages, messages...)
	broker.batches = append(broker.batches, len(messages))

	return nil
}

func (session *fakeSession) Close() error {
	return nil
}

func testOptions() Options {
	return Options{
		BufferSize:     1000,
		BatchSize:      100,
		FlushInterval:  5 * time.Millisecond,
		PublishTimeout: time.Second,
		RetryMinDelay:  time.Millisecond,
		RetryMaxDelay:  5 * time.Millisecond,
	}
}

func newTestRecorder(broker Broker, options Options) *Recorder {
	return New(zap.NewNop(), broker, options)
}

func testEvent(number int) click.Click {
	return click.Click{
		ID:         fmt.Sprintf("id-%d", number),
		OccurredAt: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC),
		AccountID:  "a1",
		ContactID:  "c2",
		Channel:    "email",
		MessageID:  "m-1",
		TargetURL:  "https://some-business.com/p",
		TargetHost: "some-business.com",
		UserAgent:  "Mozilla/5.0",
		Referer:    "https://mail.example.com/",
	}
}

func messageIDs(messages []Message) []string {
	identifiers := make([]string, 0, len(messages))
	for _, message := range messages {
		identifiers = append(identifiers, message.ID)
	}

	return identifiers
}

func uniqueIDs(messages []Message) map[string]struct{} {
	identifiers := make(map[string]struct{}, len(messages))
	for _, message := range messages {
		identifiers[message.ID] = struct{}{}
	}

	return identifiers
}

func cancelledContext(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	return ctx
}
