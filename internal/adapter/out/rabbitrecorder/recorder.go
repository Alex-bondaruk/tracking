// Package rabbitrecorder records clicks into RabbitMQ without ever blocking the caller.
package rabbitrecorder

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"clicktracker/internal/click"
)

var (
	// ErrBufferFull means the broker is too slow or down and the in-memory buffer is full.
	ErrBufferFull = errors.New("click buffer is full")
	// ErrClosed means the recorder no longer accepts clicks.
	ErrClosed = errors.New("click recorder is closed")
	// ErrNotFlushed means Close ran out of time before every buffered click was published.
	ErrNotFlushed = errors.New("clicks were not flushed")
)

// Options tunes buffering, batching and retries.
type Options struct {
	BufferSize     int
	BatchSize      int
	FlushInterval  time.Duration
	PublishTimeout time.Duration
	RetryMinDelay  time.Duration
	RetryMaxDelay  time.Duration
}

// DefaultOptions returns production settings for the given buffer size.
func DefaultOptions(bufferSize int) Options {
	return Options{
		BufferSize:     bufferSize,
		BatchSize:      500,
		FlushInterval:  50 * time.Millisecond,
		PublishTimeout: 5 * time.Second,
		RetryMinDelay:  500 * time.Millisecond,
		RetryMaxDelay:  10 * time.Second,
	}
}

// Recorder buffers clicks and publishes them in confirmed batches from one background goroutine.
type Recorder struct {
	logger  *zap.Logger
	broker  Broker
	options Options

	events chan click.Click
	// mutex makes closing the channel safe against concurrent Record calls.
	mutex    sync.RWMutex
	isClosed bool

	abort     context.CancelFunc
	done      chan struct{}
	lostCount atomic.Int64

	// session belongs to the background goroutine.
	session Session
}

// New starts the background publisher; call Close to flush it.
func New(logger *zap.Logger, broker Broker, options Options) *Recorder {
	ctx, abort := context.WithCancel(context.Background())
	recorder := &Recorder{
		logger:  logger,
		broker:  broker,
		options: options,
		events:  make(chan click.Click, options.BufferSize),
		abort:   abort,
		done:    make(chan struct{}),
	}

	go recorder.run(ctx)

	return recorder
}

// Record queues the click and returns at once; it never waits for the broker.
func (recorder *Recorder) Record(_ context.Context, event click.Click) error {
	recorder.mutex.RLock()
	defer recorder.mutex.RUnlock()

	if recorder.isClosed {
		return ErrClosed
	}

	select {
	case recorder.events <- event:
		return nil
	default:
		return ErrBufferFull
	}
}

// Close stops accepting clicks and publishes what is buffered until ctx ends.
func (recorder *Recorder) Close(ctx context.Context) error {
	recorder.mutex.Lock()
	if !recorder.isClosed {
		recorder.isClosed = true
		close(recorder.events)
	}
	recorder.mutex.Unlock()

	select {
	case <-recorder.done:
	case <-ctx.Done():
		recorder.abort()
		<-recorder.done
	}

	recorder.abort()

	lost := recorder.lostCount.Load()
	if lost > 0 {
		return fmt.Errorf("%w: %d clicks lost", ErrNotFlushed, lost)
	}

	return nil
}

func (recorder *Recorder) run(ctx context.Context) {
	defer close(recorder.done)
	defer recorder.dropSession()

	for {
		batch, isOpen := recorder.nextBatch()
		if len(batch) > 0 && !recorder.deliver(ctx, batch) {
			return
		}

		if !isOpen {
			return
		}
	}
}

// nextBatch blocks for the first click, then collects more until the batch is full or the interval passes.
// The boolean is false once the buffer is closed and drained.
func (recorder *Recorder) nextBatch() ([]click.Click, bool) {
	first, isOpen := <-recorder.events
	if !isOpen {
		return nil, false
	}

	batch := make([]click.Click, 0, recorder.options.BatchSize)
	batch = append(batch, first)

	timer := time.NewTimer(recorder.options.FlushInterval)
	defer timer.Stop()

	for len(batch) < recorder.options.BatchSize {
		select {
		case event, isOpen := <-recorder.events:
			if !isOpen {
				return batch, false
			}
			batch = append(batch, event)
		case <-timer.C:
			return batch, true
		}
	}

	return batch, true
}
