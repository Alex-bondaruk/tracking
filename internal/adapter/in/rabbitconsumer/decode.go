package rabbitconsumer

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"

	"clicktracker/internal/click"
)

const maxLoggedBody = 200

var (
	errUnsupportedType = errors.New("unsupported message type")
	errInvalidBody     = errors.New("invalid message body")
	errInvalidClick    = errors.New("invalid click")
)

// reject drops a message nobody can process; leaving it in the queue would block the worker forever.
func (consumer *Consumer) reject(delivery amqp.Delivery, reason error) {
	consumer.logger.Error("rejecting unusable message",
		zap.Error(reason), zap.String("body", preview(delivery.Body)))

	err := delivery.Nack(false, false)
	if err != nil {
		consumer.logger.Warn("reject message", zap.Error(err))
	}
}

// decode turns a message into a click; anything it cannot trust is an error.
func decode(messageType string, body []byte) (click.Click, error) {
	if messageType != click.MessageType {
		return click.Click{}, fmt.Errorf("%w: %q", errUnsupportedType, messageType)
	}

	var event click.Click

	err := json.Unmarshal(body, &event)
	if err != nil {
		return click.Click{}, fmt.Errorf("%w: %w", errInvalidBody, err)
	}

	_, err = uuid.Parse(event.ID)
	if err != nil {
		return click.Click{}, fmt.Errorf("%w: event_id: %w", errInvalidClick, err)
	}
	if event.OccurredAt.IsZero() {
		return click.Click{}, fmt.Errorf("%w: occurred_at is missing", errInvalidClick)
	}
	if event.AccountID == "" || event.ContactID == "" {
		return click.Click{}, fmt.Errorf("%w: account or contact is missing", errInvalidClick)
	}

	return event, nil
}

func preview(body []byte) string {
	if len(body) <= maxLoggedBody {
		return string(body)
	}

	return string(body[:maxLoggedBody])
}
