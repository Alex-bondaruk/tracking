package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"clicktracker/internal/click"
)

const waitTimeout = 5 * time.Second

var (
	errStore  = errors.New("store failure")
	errSource = errors.New("source failure")
	errAck    = errors.New("ack failure")
)

func TestRun_SavesBatchThenAcknowledges(t *testing.T) {
	recorder := &callRecorder{}
	first := newFakeBatch(recorder, "first", 1, 2)
	second := newFakeBatch(recorder, "second", 3)
	source := &fakeSource{results: []sourceResult{{batch: first}, {batch: second}}}
	store := &fakeStore{recorder: recorder}
	service, _ := newTestService(source, store)

	err := runUntilAcknowledged(t, service, recorder, 2)

	require.NoError(t, err)
	assert.Equal(t, []string{"save first", "ack first", "save second", "ack second"}, recorder.calls())
	assert.Equal(t, [][]string{{"first-1", "first-2"}, {"second-3"}}, store.savedIDs())
}

func TestRun_RetriesFailedSaveWithoutAcknowledgingEarly(t *testing.T) {
	recorder := &callRecorder{}
	batch := newFakeBatch(recorder, "batch", 1)
	source := &fakeSource{results: []sourceResult{{batch: batch}}}
	store := &fakeStore{recorder: recorder, errors: []error{errStore, errStore}}
	service, logs := newTestService(source, store)

	err := runUntilAcknowledged(t, service, recorder, 1)

	require.NoError(t, err)
	assert.Equal(t, []string{"save batch", "save batch", "save batch", "ack batch"}, recorder.calls())
	assert.Equal(t, 2, logs.FilterMessage("save clicks failed, will retry").Len())
}

func TestRun_PauseGrowsBetweenRetries(t *testing.T) {
	const minDelay = 20 * time.Millisecond
	recorder := &callRecorder{}
	source := &fakeSource{results: []sourceResult{{batch: newFakeBatch(recorder, "batch", 1)}}}
	store := &fakeStore{recorder: recorder, errors: []error{errStore, errStore, errStore}}
	service, _ := newTestService(source, store)
	service.options.RetryMinDelay = minDelay
	service.options.RetryMaxDelay = time.Second

	require.NoError(t, runUntilAcknowledged(t, service, recorder, 1))

	moments := store.attemptMoments()
	require.Len(t, moments, 4)
	assert.GreaterOrEqual(t, moments[2].Sub(moments[1]), 2*minDelay*9/10)
	assert.GreaterOrEqual(t, moments[3].Sub(moments[2]), 4*minDelay*9/10)
}

func TestRun_AbortsRetryWhenContextEndsWithoutAcknowledging(t *testing.T) {
	recorder := &callRecorder{}
	batch := newFakeBatch(recorder, "batch", 1)
	source := &fakeSource{results: []sourceResult{{batch: batch}}}
	store := &fakeStore{recorder: recorder, alwaysError: errStore}
	service, _ := newTestService(source, store)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	err := service.Run(t.Context(), ctx)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotContains(t, recorder.calls(), "ack batch")
}

func TestRun_AcknowledgeFailureDoesNotStopProcessing(t *testing.T) {
	recorder := &callRecorder{}
	first := newFakeBatch(recorder, "first", 1)
	first.ackError = errAck
	second := newFakeBatch(recorder, "second", 2)
	source := &fakeSource{results: []sourceResult{{batch: first}, {batch: second}}}
	service, logs := newTestService(source, &fakeStore{recorder: recorder})

	err := runUntilAcknowledged(t, service, recorder, 2)

	require.NoError(t, err)
	assert.Equal(t, []string{"save first", "ack first", "save second", "ack second"}, recorder.calls())
	assert.Equal(t, 1, logs.FilterMessage("acknowledge clicks").Len())
}

func TestRun_EmptyBatchIsAcknowledgedWithoutSaving(t *testing.T) {
	recorder := &callRecorder{}
	source := &fakeSource{results: []sourceResult{{batch: newFakeBatch(recorder, "empty")}}}
	store := &fakeStore{recorder: recorder}
	service, _ := newTestService(source, store)

	err := runUntilAcknowledged(t, service, recorder, 1)

	require.NoError(t, err)
	assert.Equal(t, []string{"ack empty"}, recorder.calls())
	assert.Empty(t, store.savedIDs())
}

func TestRun_SourceFailureEndsRun(t *testing.T) {
	source := &fakeSource{results: []sourceResult{{err: errSource}}}
	service, _ := newTestService(source, &fakeStore{recorder: &callRecorder{}})

	err := service.Run(t.Context(), t.Context())

	require.ErrorIs(t, err, errSource)
}

func TestRun_StoppingSavesBatchInHandThenReturns(t *testing.T) {
	recorder := &callRecorder{}
	batch := newFakeBatch(recorder, "last", 1)
	source := &fakeSource{results: []sourceResult{{batch: batch, isReturnedOnStop: true}}}
	store := &fakeStore{recorder: recorder}
	service, _ := newTestService(source, store)
	stopContext, stop := context.WithCancel(t.Context())
	defer stop()
	result := make(chan error, 1)
	go func() { result <- service.Run(stopContext, t.Context()) }()
	require.Eventually(t, func() bool { return source.isWaiting() }, waitTimeout, time.Millisecond)

	stop()

	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(waitTimeout):
		require.FailNow(t, "Run did not return after the stop context ended")
	}
	assert.Equal(t, []string{"save last", "ack last"}, recorder.calls())
}

func TestRun_RetriesAreLoggedWithAttemptNumber(t *testing.T) {
	recorder := &callRecorder{}
	source := &fakeSource{results: []sourceResult{{batch: newFakeBatch(recorder, "batch", 1)}}}
	store := &fakeStore{recorder: recorder, errors: []error{errStore, errStore}}
	service, logs := newTestService(source, store)

	require.NoError(t, runUntilAcknowledged(t, service, recorder, 1))

	entries := logs.FilterMessage("save clicks failed, will retry").All()
	require.Len(t, entries, 2)
	assert.Equal(t, int64(1), entries[0].ContextMap()["attempt"])
	assert.Equal(t, int64(2), entries[1].ContextMap()["attempt"])
	assert.Equal(t, 0, logs.FilterMessage("save clicks keeps failing, worker is stuck").Len())
}

func TestRun_LongFailureIsLoggedAsError(t *testing.T) {
	recorder := &callRecorder{}
	source := &fakeSource{results: []sourceResult{{batch: newFakeBatch(recorder, "batch", 1)}}}
	store := &fakeStore{recorder: recorder, errors: []error{errStore}}
	service, logs := newTestServiceStuckAfter(source, store, time.Nanosecond)

	require.NoError(t, runUntilAcknowledged(t, service, recorder, 1))

	entries := logs.FilterMessage("save clicks keeps failing, worker is stuck").All()
	require.Len(t, entries, 1)
	assert.Equal(t, zap.ErrorLevel, entries[0].Level)
	assert.Equal(t, 0, logs.FilterMessage("save clicks failed, will retry").Len())
}

func TestDefaultOptions(t *testing.T) {
	assert.Equal(t, Options{RetryMinDelay: 500 * time.Millisecond, RetryMaxDelay: 10 * time.Second, StuckAfter: time.Minute}, DefaultOptions())
}

type callRecorder struct {
	mutex sync.Mutex
	log   []string
}

func (recorder *callRecorder) add(call string) {
	recorder.mutex.Lock()
	defer recorder.mutex.Unlock()

	recorder.log = append(recorder.log, call)
}

func (recorder *callRecorder) countPrefix(prefix string) int {
	count := 0
	for _, call := range recorder.calls() {
		if strings.HasPrefix(call, prefix) {
			count++
		}
	}

	return count
}

func (recorder *callRecorder) calls() []string {
	recorder.mutex.Lock()
	defer recorder.mutex.Unlock()

	return append([]string(nil), recorder.log...)
}

type fakeBatch struct {
	recorder *callRecorder
	name     string
	clicks   []click.Click
	ackError error
}

func newFakeBatch(recorder *callRecorder, name string, numbers ...int) *fakeBatch {
	clicks := make([]click.Click, 0, len(numbers))
	for _, number := range numbers {
		clicks = append(clicks, click.Click{ID: fmt.Sprintf("%s-%d", name, number)})
	}

	return &fakeBatch{recorder: recorder, name: name, clicks: clicks}
}

func (batch *fakeBatch) Clicks() []click.Click {
	return batch.clicks
}

func (batch *fakeBatch) Acknowledge() error {
	batch.recorder.add("ack " + batch.name)

	return batch.ackError
}

type sourceResult struct {
	batch Batch
	err   error
	// isReturnedOnStop makes the source block until its context ends, then return the batch.
	isReturnedOnStop bool
}

type fakeSource struct {
	mutex   sync.Mutex
	results []sourceResult
	waiting bool
}

func (source *fakeSource) Receive(ctx context.Context) (Batch, error) {
	source.mutex.Lock()
	if len(source.results) == 0 {
		source.mutex.Unlock()
		<-ctx.Done()

		return nil, ctx.Err()
	}
	result := source.results[0]
	source.results = source.results[1:]
	source.mutex.Unlock()

	if result.isReturnedOnStop {
		source.mutex.Lock()
		source.waiting = true
		source.mutex.Unlock()
		<-ctx.Done()
	}

	return result.batch, result.err
}

func (source *fakeSource) isWaiting() bool {
	source.mutex.Lock()
	defer source.mutex.Unlock()

	return source.waiting
}

type fakeStore struct {
	mutex       sync.Mutex
	recorder    *callRecorder
	errors      []error
	alwaysError error
	saved       [][]string
	moments     []time.Time
}

func (store *fakeStore) Save(_ context.Context, events []click.Click) error {
	store.mutex.Lock()
	defer store.mutex.Unlock()

	store.moments = append(store.moments, time.Now())
	store.recorder.add("save " + batchName(events))

	if store.alwaysError != nil {
		return store.alwaysError
	}
	if len(store.errors) > 0 {
		err := store.errors[0]
		store.errors = store.errors[1:]

		return err
	}

	identifiers := make([]string, 0, len(events))
	for _, event := range events {
		identifiers = append(identifiers, event.ID)
	}
	store.saved = append(store.saved, identifiers)

	return nil
}

func (store *fakeStore) savedIDs() [][]string {
	store.mutex.Lock()
	defer store.mutex.Unlock()

	return append([][]string(nil), store.saved...)
}

func (store *fakeStore) attemptMoments() []time.Time {
	store.mutex.Lock()
	defer store.mutex.Unlock()

	return append([]time.Time(nil), store.moments...)
}

// batchName recovers the fake batch name from a click ID of the form "name-number".
func batchName(events []click.Click) string {
	name, _, _ := strings.Cut(events[0].ID, "-")

	return name
}

func newTestService(source Source, store click.Store) (*Service, *observer.ObservedLogs) {
	return newTestServiceStuckAfter(source, store, time.Hour)
}

func newTestServiceStuckAfter(source Source, store click.Store, stuckAfter time.Duration) (*Service, *observer.ObservedLogs) {
	core, logs := observer.New(zap.WarnLevel)
	options := Options{RetryMinDelay: time.Millisecond, RetryMaxDelay: 5 * time.Millisecond, StuckAfter: stuckAfter}

	return NewService(zap.New(core), source, store, options), logs
}

// runUntilAcknowledged runs the service, stops it after the given number of acknowledgements and returns Run's result.
func runUntilAcknowledged(t *testing.T, service *Service, recorder *callRecorder, count int) error {
	t.Helper()

	stopContext, stop := context.WithCancel(t.Context())
	defer stop()
	result := make(chan error, 1)
	go func() { result <- service.Run(stopContext, t.Context()) }()
	require.Eventually(t, func() bool { return recorder.countPrefix("ack ") >= count }, waitTimeout, time.Millisecond)
	stop()

	select {
	case err := <-result:
		return err
	case <-time.After(waitTimeout):
		require.FailNow(t, "Run did not return")
		return nil
	}
}
