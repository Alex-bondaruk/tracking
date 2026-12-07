// Package rabbitconsumer reads click messages from RabbitMQ in acknowledged batches.
package rabbitconsumer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"

	"clicktracker/internal/app/ingest"
)

const (
	dialTimeout      = 5 * time.Second
	maxPrefetchCount = 65535
)

var errConnectionLost = errors.New("rabbitmq connection lost")

// Options tunes batching and reconnects.
type Options struct {
	BatchSize     int
	FlushInterval time.Duration
	RetryMinDelay time.Duration
	RetryMaxDelay time.Duration
}

// DefaultOptions returns production settings for the given batch size.
func DefaultOptions(batchSize int, flushInterval time.Duration) Options {
	return Options{
		BatchSize:     batchSize,
		FlushInterval: flushInterval,
		RetryMinDelay: 500 * time.Millisecond,
		RetryMaxDelay: 10 * time.Second,
	}
}

// Consumer implements ingest.Source on top of a RabbitMQ queue.
type Consumer struct {
	logger  *zap.Logger
	url     string
	queue   string
	options Options

	mutex   sync.Mutex
	session *session
}

var _ ingest.Source = (*Consumer)(nil)

type session struct {
	connection *amqp.Connection
	channel    *amqp.Channel
	deliveries <-chan amqp.Delivery
}

// New creates a consumer for an already validated RabbitMQ url.
func New(logger *zap.Logger, rawURL string, queue string, options Options) *Consumer {
	return &Consumer{logger: logger, url: rawURL, queue: queue, options: options}
}

// Receive implements ingest.Source; connection problems are retried inside until ctx ends.
func (consumer *Consumer) Receive(ctx context.Context) (ingest.Batch, error) {
	delay := consumer.options.RetryMinDelay

	for {
		batch, err := consumer.receiveOnce(ctx)
		if err == nil {
			return batch, nil
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("receive clicks: %w", ctx.Err())
		}

		consumer.logger.Warn("receive clicks failed, will reconnect",
			zap.Error(err), zap.Duration("retry_in", delay))
		consumer.dropSession()

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("receive clicks: %w", ctx.Err())
		case <-timer.C:
		}

		delay = min(delay*2, consumer.options.RetryMaxDelay)
	}
}

// Close drops the broker connection; unacknowledged messages return to the queue.
func (consumer *Consumer) Close() {
	consumer.dropSession()
}

func (consumer *Consumer) ensureSession() (*session, error) {
	consumer.mutex.Lock()
	defer consumer.mutex.Unlock()

	if consumer.session != nil {
		return consumer.session, nil
	}

	opened, err := consumer.open()
	if err != nil {
		return nil, err
	}

	consumer.session = opened

	return opened, nil
}

func (consumer *Consumer) open() (*session, error) {
	connection, err := amqp.DialConfig(consumer.url, amqp.Config{Dial: amqp.DefaultDial(dialTimeout)})
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}

	channel, err := connection.Channel()
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("open channel: %w", err)
	}

	_, err = channel.QueueDeclare(consumer.queue, true, false, false, false, nil)
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("declare queue %s: %w", consumer.queue, err)
	}

	// Twice the batch keeps the next batch ready while the current one is being stored.
	err = channel.Qos(min(consumer.options.BatchSize*2, maxPrefetchCount), 0, false)
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("set prefetch: %w", err)
	}

	deliveries, err := channel.Consume(consumer.queue, "", false, false, false, false, nil)
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("consume %s: %w", consumer.queue, err)
	}

	return &session{connection: connection, channel: channel, deliveries: deliveries}, nil
}

func (consumer *Consumer) dropSession() {
	consumer.mutex.Lock()
	defer consumer.mutex.Unlock()

	if consumer.session == nil {
		return
	}

	_ = consumer.session.connection.Close()
	consumer.session = nil
}
