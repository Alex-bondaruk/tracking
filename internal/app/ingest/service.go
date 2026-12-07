// Package ingest moves clicks from the queue into permanent storage.
package ingest

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"

	"clicktracker/internal/click"
)

// Batch is a group of clicks taken from the queue; they stay owned by the queue until acknowledged.
type Batch interface {
	Clicks() []click.Click
	// Acknowledge tells the queue the clicks are stored; unacknowledged clicks are delivered again.
	Acknowledge() error
}

// Source delivers batches from the queue.
type Source interface {
	// Receive blocks until a batch is ready.
	// When ctx ends it returns the clicks collected so far, or ctx's error if none.
	Receive(ctx context.Context) (Batch, error)
}

// Options controls how failed saves are retried.
type Options struct {
	RetryMinDelay time.Duration
	RetryMaxDelay time.Duration
	// StuckAfter is how long saves may keep failing before every retry is logged as an error.
	StuckAfter time.Duration
}

// DefaultOptions returns production retry settings.
func DefaultOptions() Options {
	return Options{RetryMinDelay: 500 * time.Millisecond, RetryMaxDelay: 10 * time.Second, StuckAfter: time.Minute}
}

// Service saves every received batch, then acknowledges it.
type Service struct {
	logger  *zap.Logger
	source  Source
	store   click.Store
	options Options
}

// NewService returns a Service that has not started yet.
func NewService(logger *zap.Logger, source Source, store click.Store, options Options) *Service {
	return &Service{logger: logger, source: source, store: store, options: options}
}

// Run processes batches until stopContext ends; the batch in hand is still saved first.
// saveContext aborts a save that keeps failing.
func (service *Service) Run(stopContext, saveContext context.Context) error {
	for {
		batch, err := service.source.Receive(stopContext)
		if err != nil {
			if stopContext.Err() != nil {
				return nil
			}

			return fmt.Errorf("receive clicks: %w", err)
		}

		err = service.persist(saveContext, batch)
		if err != nil {
			return err
		}
	}
}

func (service *Service) persist(ctx context.Context, batch Batch) error {
	clicks := batch.Clicks()

	if len(clicks) > 0 {
		err := service.saveWithRetry(ctx, clicks)
		if err != nil {
			return err
		}
	}

	err := batch.Acknowledge()
	if err != nil {
		// The queue will deliver these clicks again; the store ignores duplicates.
		service.logger.Error("acknowledge clicks", zap.Int("count", len(clicks)), zap.Error(err))
	}

	return nil
}

func (service *Service) saveWithRetry(ctx context.Context, clicks []click.Click) error {
	delay := service.options.RetryMinDelay
	startedAt := time.Now()

	for attempt := 1; ; attempt++ {
		err := service.store.Save(ctx, clicks)
		if err == nil {
			return nil
		}

		service.logRetry(err, len(clicks), attempt, time.Since(startedAt), delay)

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("save clicks: %w", ctx.Err())
		case <-timer.C:
		}

		delay = min(delay*2, service.options.RetryMaxDelay)
	}
}

// logRetry reports a failed save; after StuckAfter it becomes an error so operators notice a stuck worker.
func (service *Service) logRetry(err error, count int, attempt int, failingFor time.Duration, delay time.Duration) {
	fields := []zap.Field{
		zap.Error(err),
		zap.Int("count", count),
		zap.Int("attempt", attempt),
		zap.Duration("failing_for", failingFor),
		zap.Duration("retry_in", delay),
	}

	if failingFor >= service.options.StuckAfter {
		service.logger.Error("save clicks keeps failing, worker is stuck", fields...)
		return
	}

	service.logger.Warn("save clicks failed, will retry", fields...)
}
