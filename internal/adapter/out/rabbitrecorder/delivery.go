package rabbitrecorder

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.uber.org/zap"

	"clicktracker/internal/click"
)

// deliver publishes the batch; false means shutdown gave up on the broker and the batch was abandoned.
func (recorder *Recorder) deliver(ctx context.Context, batch []click.Click) bool {
	if recorder.publishWithRetry(ctx, recorder.encode(batch)) {
		return true
	}

	recorder.abandon(batch)

	return false
}

// publishWithRetry repeats the whole batch until the broker confirms it; false means ctx ended first.
func (recorder *Recorder) publishWithRetry(ctx context.Context, messages []Message) bool {
	delay := recorder.options.RetryMinDelay

	for {
		err := recorder.publishOnce(ctx, messages)
		if err == nil {
			return true
		}

		recorder.logger.Warn("publish clicks failed, will retry",
			zap.Error(err), zap.Int("batch_size", len(messages)), zap.Duration("retry_in", delay))
		recorder.dropSession()

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}

		delay = min(delay*2, recorder.options.RetryMaxDelay)
	}
}

// abandon counts the batch and everything still buffered as lost.
// Close has already closed the buffer, so reading it to the end terminates.
func (recorder *Recorder) abandon(batch []click.Click) {
	lost := len(batch)
	for range recorder.events {
		lost++
	}

	recorder.lostCount.Add(int64(lost))
}

func (recorder *Recorder) publishOnce(ctx context.Context, messages []Message) error {
	attemptContext, cancel := context.WithTimeout(ctx, recorder.options.PublishTimeout)
	defer cancel()

	err := recorder.ensureSession(attemptContext)
	if err != nil {
		return err
	}

	return recorder.session.PublishBatch(attemptContext, messages)
}

// ensureSession opens the broker session when there is none.
func (recorder *Recorder) ensureSession(ctx context.Context) error {
	if recorder.session != nil {
		return nil
	}

	opened, err := recorder.broker.Open(ctx)
	if err != nil {
		return fmt.Errorf("open session: %w", err)
	}

	recorder.session = opened

	return nil
}

func (recorder *Recorder) dropSession() {
	if recorder.session == nil {
		return
	}

	_ = recorder.session.Close()
	recorder.session = nil
}

func (recorder *Recorder) encode(batch []click.Click) []Message {
	messages := make([]Message, 0, len(batch))

	for _, event := range batch {
		body, err := json.Marshal(event)
		if err != nil {
			recorder.logger.Error("encode click", zap.String("event_id", event.ID), zap.Error(err))
			continue
		}

		messages = append(messages, Message{ID: event.ID, Type: click.MessageType, Timestamp: event.OccurredAt, Body: body})
	}

	return messages
}
