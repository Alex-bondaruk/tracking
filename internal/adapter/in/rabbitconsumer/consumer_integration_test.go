//go:build integration

package rabbitconsumer

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"clicktracker/internal/click"
)

const brokerURLEnv = "TRACKER_TEST_RABBITMQ_URL"

func TestIntegration_ReceiveReturnsFullBatchAndAcknowledgesIt(t *testing.T) {
	harness := newHarness(t, Options{BatchSize: 10, FlushInterval: time.Minute})
	published := harness.publishClicks(t, 25)

	first := harness.receive(t)
	second := harness.receive(t)

	assert.Len(t, first.Clicks(), 10)
	assert.Len(t, second.Clicks(), 10)
	assert.Equal(t, ids(published[:20]), ids(append(first.Clicks(), second.Clicks()...)), "order must be kept")
	require.NoError(t, first.Acknowledge())
	require.NoError(t, second.Acknowledge())
	// Closing returns prefetched but unacknowledged messages to the queue, so only the 5 unprocessed remain.
	harness.consumer.Close()
	assert.Equal(t, 5, harness.waitForQueueSize(t, 5), "only the unreceived messages remain")
}

func TestIntegration_ReceiveFlushesPartialBatchAfterInterval(t *testing.T) {
	harness := newHarness(t, Options{BatchSize: 100, FlushInterval: 100 * time.Millisecond})
	harness.publishClicks(t, 3)

	startedAt := time.Now()
	batch := harness.receive(t)

	assert.Len(t, batch.Clicks(), 3)
	assert.Less(t, time.Since(startedAt), 3*time.Second)
}

func TestIntegration_UnusableMessagesAreRejectedAndGoodOnesKept(t *testing.T) {
	harness := newHarness(t, Options{BatchSize: 3, FlushInterval: 200 * time.Millisecond})
	harness.publishRaw(t, "click.v1", []byte("{broken json"))
	harness.publishRaw(t, "click.v2", []byte(`{}`))
	good := harness.publishClicks(t, 2)
	harness.publishRaw(t, "click.v1", []byte(`{"event_id":"nope"}`))
	good = append(good, harness.publishClicks(t, 1)...)

	batch := harness.receive(t)

	assert.Equal(t, ids(good), ids(batch.Clicks()))
	require.NoError(t, batch.Acknowledge())
	// Anything rejected with requeue, or left unacknowledged, would reappear here after closing.
	harness.consumer.Close()
	assert.Equal(t, 0, harness.waitForQueueSize(t, 0), "rejected messages must not stay in the queue")
	assert.Equal(t, 3, harness.logs.FilterMessage("rejecting unusable message").Len(), "every unusable message must be logged")
}

func TestIntegration_UnacknowledgedMessagesAreDeliveredAgain(t *testing.T) {
	harness := newHarness(t, Options{BatchSize: 5, FlushInterval: time.Minute})
	published := harness.publishClicks(t, 5)
	first := harness.receive(t)
	require.Len(t, first.Clicks(), 5)

	harness.consumer.Close()
	again := harness.receive(t)

	assert.Equal(t, ids(published), ids(again.Clicks()))
	require.NoError(t, again.Acknowledge())
}

func TestIntegration_StopReturnsClicksCollectedSoFar(t *testing.T) {
	harness := newHarness(t, Options{BatchSize: 100, FlushInterval: time.Minute})
	harness.publishClicks(t, 4)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	batch, err := harness.consumer.Receive(ctx)

	require.NoError(t, err)
	assert.Len(t, batch.Clicks(), 4)
	require.NoError(t, batch.Acknowledge())
}

func TestIntegration_StopWithoutMessagesReturnsContextError(t *testing.T) {
	harness := newHarness(t, Options{BatchSize: 100, FlushInterval: time.Minute})
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	batch, err := harness.consumer.Receive(ctx)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Nil(t, batch)
}

func TestIntegration_ReceiveKeepsRetryingWhileBrokerIsUnreachable(t *testing.T) {
	consumer := New(zap.NewNop(), "amqp://guest:guest@127.0.0.1:1/", "clicks", Options{
		BatchSize: 10, FlushInterval: time.Second, RetryMinDelay: 10 * time.Millisecond, RetryMaxDelay: 20 * time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	batch, err := consumer.Receive(ctx)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Nil(t, batch)
}

type harness struct {
	consumer *Consumer
	channel  *amqp.Channel
	queue    string
	logs     *observer.ObservedLogs
}

func newHarness(t *testing.T, options Options) *harness {
	t.Helper()

	brokerURL := os.Getenv(brokerURLEnv)
	if brokerURL == "" {
		t.Skipf("%s is not set", brokerURLEnv)
	}
	options.RetryMinDelay = 10 * time.Millisecond
	options.RetryMaxDelay = 50 * time.Millisecond
	queue := fmt.Sprintf("consumer-test-%d", time.Now().UnixNano())

	connection, err := amqp.Dial(brokerURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	channel, err := connection.Channel()
	require.NoError(t, err)
	_, err = channel.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = channel.QueueDelete(queue, false, false, false) })

	core, logs := observer.New(zap.ErrorLevel)
	consumer := New(zap.New(core), brokerURL, queue, options)
	t.Cleanup(consumer.Close)

	return &harness{consumer: consumer, channel: channel, queue: queue, logs: logs}
}

func (harness *harness) publishClicks(t *testing.T, count int) []click.Click {
	t.Helper()

	published := make([]click.Click, 0, count)
	for range count {
		event := validClick()
		event.ID = uuid.Must(uuid.NewV7()).String()
		harness.publishRaw(t, "click.v1", encode(t, event))
		published = append(published, event)
	}

	return published
}

func (harness *harness) publishRaw(t *testing.T, messageType string, body []byte) {
	t.Helper()

	err := harness.channel.PublishWithContext(t.Context(), "", harness.queue, false, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, Type: messageType, Body: body,
	})
	require.NoError(t, err)
}

func (harness *harness) receive(t *testing.T) interface {
	Clicks() []click.Click
	Acknowledge() error
} {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	batch, err := harness.consumer.Receive(ctx)
	require.NoError(t, err)

	return batch
}

// waitForQueueSize waits until the broker reports the expected number of ready messages.
func (harness *harness) waitForQueueSize(t *testing.T, want int) int {
	t.Helper()

	size := -1
	require.Eventually(t, func() bool {
		queue, err := harness.channel.QueueDeclarePassive(harness.queue, true, false, false, false, nil)
		if err != nil {
			return false
		}
		size = queue.Messages
		return size == want
	}, 5*time.Second, 50*time.Millisecond)

	return size
}

func ids(events []click.Click) []string {
	identifiers := make([]string, 0, len(events))
	for _, event := range events {
		identifiers = append(identifiers, event.ID)
	}

	return identifiers
}
