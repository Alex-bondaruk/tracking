package rabbitrecorder

import (
	"context"
	"errors"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	dialTimeout = 5 * time.Second
	contentType = "application/json"
)

var errNotConfirmed = errors.New("broker did not confirm the message")

// Message is one queue message ready to be published.
type Message struct {
	ID        string
	Type      string
	Timestamp time.Time
	Body      []byte
}

// Broker opens sessions to the message broker.
type Broker interface {
	Open(ctx context.Context) (Session, error)
}

// Session publishes batches over one broker connection.
type Session interface {
	// PublishBatch returns nil only when the broker confirmed every message.
	PublishBatch(ctx context.Context, messages []Message) error
	Close() error
}

// AMQPBroker is a Broker backed by RabbitMQ.
type AMQPBroker struct {
	url   string
	queue string
}

// NewAMQPBroker creates a broker for an already validated RabbitMQ url.
func NewAMQPBroker(rawURL string, queue string) *AMQPBroker {
	return &AMQPBroker{url: rawURL, queue: queue}
}

// Open connects, enables publisher confirms and declares the durable queue.
func (broker *AMQPBroker) Open(ctx context.Context) (Session, error) {
	err := ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("open session: %w", err)
	}

	connection, err := amqp.DialConfig(broker.url, amqp.Config{Dial: amqp.DefaultDial(dialTimeout)})
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}

	channel, err := connection.Channel()
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("open channel: %w", err)
	}

	err = channel.Confirm(false)
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("enable confirms: %w", err)
	}

	_, err = channel.QueueDeclare(broker.queue, true, false, false, false, nil)
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("declare queue %s: %w", broker.queue, err)
	}

	return &amqpSession{connection: connection, channel: channel, queue: broker.queue}, nil
}

// confirmation is the broker's answer to one published message.
type confirmation interface {
	WaitContext(ctx context.Context) (bool, error)
}

type amqpSession struct {
	connection *amqp.Connection
	channel    *amqp.Channel
	queue      string
}

func (session *amqpSession) PublishBatch(ctx context.Context, messages []Message) error {
	confirmations := make([]confirmation, 0, len(messages))

	for _, message := range messages {
		deferred, err := session.channel.PublishWithDeferredConfirmWithContext(
			ctx, "", session.queue, false, false, amqp.Publishing{
				ContentType:  contentType,
				DeliveryMode: amqp.Persistent,
				MessageId:    message.ID,
				Type:         message.Type,
				Timestamp:    message.Timestamp,
				Body:         message.Body,
			})
		if err != nil {
			return fmt.Errorf("publish: %w", err)
		}

		confirmations = append(confirmations, deferred)
	}

	return awaitConfirmations(ctx, confirmations)
}

func awaitConfirmations(ctx context.Context, confirmations []confirmation) error {
	for _, pending := range confirmations {
		isAcknowledged, err := pending.WaitContext(ctx)
		if err != nil {
			return fmt.Errorf("wait for confirmation: %w", err)
		}
		if !isAcknowledged {
			return errNotConfirmed
		}
	}

	return nil
}

func (session *amqpSession) Close() error {
	err := session.connection.Close()
	if err != nil {
		return fmt.Errorf("close connection: %w", err)
	}

	return nil
}
