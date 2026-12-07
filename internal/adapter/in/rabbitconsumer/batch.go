package rabbitconsumer

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"clicktracker/internal/click"
)

func (consumer *Consumer) receiveOnce(ctx context.Context) (*deliveredBatch, error) {
	current, err := consumer.ensureSession()
	if err != nil {
		return nil, err
	}

	var (
		clicks   []click.Click
		lastTag  uint64
		timer    *time.Timer
		deadline <-chan time.Time
	)
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for len(clicks) < consumer.options.BatchSize {
		select {
		case delivery, isOpen := <-current.deliveries:
			if !isOpen {
				return nil, errConnectionLost
			}

			event, err := decode(delivery.Type, delivery.Body)
			if err != nil {
				consumer.reject(delivery, err)
				continue
			}

			clicks = append(clicks, event)
			lastTag = delivery.DeliveryTag
			if timer == nil {
				timer = time.NewTimer(consumer.options.FlushInterval)
				deadline = timer.C
			}
		case <-deadline:
			return current.newBatch(clicks, lastTag), nil
		case <-ctx.Done():
			if len(clicks) == 0 {
				return nil, fmt.Errorf("wait for clicks: %w", ctx.Err())
			}

			return current.newBatch(clicks, lastTag), nil
		}
	}

	return current.newBatch(clicks, lastTag), nil
}

// newBatch binds collected clicks to the channel they came from, which must acknowledge them.
func (current *session) newBatch(clicks []click.Click, lastTag uint64) *deliveredBatch {
	return &deliveredBatch{clicks: clicks, channel: current.channel, lastTag: lastTag}
}

type deliveredBatch struct {
	clicks  []click.Click
	channel *amqp.Channel
	lastTag uint64
}

func (batch *deliveredBatch) Clicks() []click.Click {
	return batch.clicks
}

// Acknowledge confirms this batch and everything before it, including messages already rejected.
// An empty batch is skipped: delivery tag 0 with "multiple" would acknowledge every message in flight.
func (batch *deliveredBatch) Acknowledge() error {
	if len(batch.clicks) == 0 {
		return nil
	}

	err := batch.channel.Ack(batch.lastTag, true)
	if err != nil {
		return fmt.Errorf("ack up to tag %d: %w", batch.lastTag, err)
	}

	return nil
}
