//go:build integration

package rabbitrecorder

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"clicktracker/internal/click"
)

const brokerURLEnv = "TRACKER_TEST_RABBITMQ_URL"

func TestIntegration_PublishesPersistentMessagesToDurableQueue(t *testing.T) {
	brokerURL := requireBrokerURL(t)
	queue := fmt.Sprintf("clicks-test-%d", time.Now().UnixNano())
	broker := NewAMQPBroker(brokerURL, queue)
	recorder := New(zap.NewNop(), broker, DefaultOptions(1000))
	const eventCount = 250

	for number := range eventCount {
		require.NoError(t, recorder.Record(t.Context(), testEvent(number)))
	}
	require.NoError(t, recorder.Close(t.Context()))

	channel := openChannel(t, brokerURL)
	t.Cleanup(func() { _, _ = channel.QueueDelete(queue, false, false, false) })
	seen := make(map[string]struct{}, eventCount)
	for range eventCount {
		delivery, isFound, err := channel.Get(queue, true)
		require.NoError(t, err)
		require.True(t, isFound, "queue ran out of messages")

		var decoded click.Click
		require.NoError(t, json.Unmarshal(delivery.Body, &decoded))
		assert.Equal(t, decoded.ID, delivery.MessageId)
		assert.Equal(t, "click.v1", delivery.Type)
		assert.Equal(t, "application/json", delivery.ContentType)
		assert.Equal(t, amqp.Persistent, delivery.DeliveryMode)
		seen[decoded.ID] = struct{}{}
	}
	assert.Len(t, seen, eventCount)
}

func TestIntegration_QueueIsDurable(t *testing.T) {
	brokerURL := requireBrokerURL(t)
	queue := fmt.Sprintf("clicks-test-durable-%d", time.Now().UnixNano())
	broker := NewAMQPBroker(brokerURL, queue)

	session, err := broker.Open(t.Context())
	require.NoError(t, err)
	require.NoError(t, session.Close())

	channel := openChannel(t, brokerURL)
	t.Cleanup(func() { _, _ = channel.QueueDelete(queue, false, false, false) })
	// Re-declaring with durable=true fails with a precondition error if the queue was created non-durable.
	_, err = channel.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
}

func TestIntegration_OpenFailsForUnreachableBroker(t *testing.T) {
	broker := NewAMQPBroker("amqp://guest:guest@127.0.0.1:1/", "clicks")

	session, err := broker.Open(t.Context())

	require.Error(t, err)
	assert.Nil(t, session)
}

func requireBrokerURL(t *testing.T) string {
	t.Helper()

	brokerURL := os.Getenv(brokerURLEnv)
	if brokerURL == "" {
		t.Skipf("%s is not set", brokerURLEnv)
	}

	return brokerURL
}

func openChannel(t *testing.T, brokerURL string) *amqp.Channel {
	t.Helper()

	connection, err := amqp.Dial(brokerURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	channel, err := connection.Channel()
	require.NoError(t, err)

	return channel
}
