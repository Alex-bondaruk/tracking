package tracking

import (
	"context"
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"clicktracker/internal/app/link"
	"clicktracker/internal/click"
)

const (
	targetText  = "https://some-business.com/my-awesome-product"
	testEventID = "0194f3a2-7c1e-7d3b-9a4e-5b6c7d8e9f01"
)

var errTest = errors.New("test failure")

func TestTrackClick_RecordsEvent(t *testing.T) {
	recorder := &fakeRecorder{}
	service, logs := newTestService(recorder, fixedIDGenerator(testEventID, nil))

	target, err := service.TrackClick(t.Context(), validCommand(targetText))

	require.NoError(t, err)
	assert.Equal(t, targetText, target.String())
	assert.Equal(t, []click.Click{{
		ID:         testEventID,
		OccurredAt: testTime().UTC(),
		AccountID:  "a1",
		ContactID:  "c2",
		Channel:    click.ChannelUnknown,
		TargetURL:  targetText,
		TargetHost: "some-business.com",
		UserAgent:  "Mozilla/5.0",
		Referer:    "https://mail.example.com/",
	}}, recorder.events)
	assert.Equal(t, 0, logs.Len())
}

func TestTrackClick_RecordsChannelAndMessage(t *testing.T) {
	recorder := &fakeRecorder{}
	service, _ := newTestService(recorder, fixedIDGenerator(testEventID, nil))
	command := validCommand(targetText)
	command.Channel = "email"
	command.MessageID = "m-17"

	_, err := service.TrackClick(t.Context(), command)

	require.NoError(t, err)
	require.Len(t, recorder.events, 1)
	assert.Equal(t, "email", recorder.events[0].Channel)
	assert.Equal(t, "m-17", recorder.events[0].MessageID)
}

func TestTrackClick_StoresTimeInUTC(t *testing.T) {
	recorder := &fakeRecorder{}
	service, _ := newTestService(recorder, fixedIDGenerator(testEventID, nil))

	_, err := service.TrackClick(t.Context(), validCommand(targetText))

	require.NoError(t, err)
	require.Len(t, recorder.events, 1)
	assert.Equal(t, time.UTC, recorder.events[0].OccurredAt.Location())
	assert.True(t, testTime().Equal(recorder.events[0].OccurredAt))
}

func TestTrackClick_LowercasesTargetHost(t *testing.T) {
	recorder := &fakeRecorder{}
	service, _ := newTestService(recorder, fixedIDGenerator(testEventID, nil))

	_, err := service.TrackClick(t.Context(), validCommand("https://Some-Business.COM/Path"))

	require.NoError(t, err)
	require.Len(t, recorder.events, 1)
	assert.Equal(t, "some-business.com", recorder.events[0].TargetHost)
	assert.Equal(t, "https://Some-Business.COM/Path", recorder.events[0].TargetURL)
}

func TestTrackClick_InvalidLinkRecordsNothing(t *testing.T) {
	recorder := &fakeRecorder{}
	service, _ := newTestService(recorder, fixedIDGenerator(testEventID, nil))
	command := validCommand(targetText)
	command.EncodedLink = ""

	target, err := service.TrackClick(t.Context(), command)

	require.ErrorIs(t, err, ErrInvalidLink)
	require.ErrorIs(t, err, link.ErrEmpty)
	assert.Nil(t, target)
	assert.Empty(t, recorder.events)
}

func TestTrackClick_RecorderFailureStillReturnsTarget(t *testing.T) {
	recorder := &fakeRecorder{err: errTest}
	service, logs := newTestService(recorder, fixedIDGenerator(testEventID, nil))

	target, err := service.TrackClick(t.Context(), validCommand(targetText))

	require.NoError(t, err)
	assert.Equal(t, targetText, target.String())
	require.Equal(t, 1, logs.Len())
	entry := logs.All()[0]
	assert.Equal(t, "record click", entry.Message)
	assert.Equal(t, testEventID, entry.ContextMap()["event_id"])
}

func TestTrackClick_IDFailureStillReturnsTarget(t *testing.T) {
	recorder := &fakeRecorder{}
	service, logs := newTestService(recorder, fixedIDGenerator("", errTest))

	target, err := service.TrackClick(t.Context(), validCommand(targetText))

	require.NoError(t, err)
	assert.Equal(t, targetText, target.String())
	assert.Empty(t, recorder.events)
	require.Equal(t, 1, logs.Len())
	assert.Equal(t, "generate click id", logs.All()[0].Message)
}

func TestTrackClick_RecordingIgnoresCancelledRequest(t *testing.T) {
	recorder := &fakeRecorder{}
	service, _ := newTestService(recorder, fixedIDGenerator(testEventID, nil))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := service.TrackClick(ctx, validCommand(targetText))

	require.NoError(t, err)
	require.Len(t, recorder.contextErrors, 1)
	assert.NoError(t, recorder.contextErrors[0])
}

func TestNewService_UsesRealClockAndUUIDv7(t *testing.T) {
	recorder := &fakeRecorder{}
	service := NewService(zap.NewNop(), recorder)

	_, err := service.TrackClick(t.Context(), validCommand(targetText))

	require.NoError(t, err)
	require.Len(t, recorder.events, 1)
	event := recorder.events[0]
	id, err := uuid.Parse(event.ID)
	require.NoError(t, err)
	assert.Equal(t, uuid.Version(7), id.Version())
	assert.WithinDuration(t, time.Now(), event.OccurredAt, time.Minute)
	assert.Equal(t, time.UTC, event.OccurredAt.Location())
}

func TestNewEventID_IsUniqueAndOrdered(t *testing.T) {
	first, err := newEventID()
	require.NoError(t, err)
	second, err := newEventID()
	require.NoError(t, err)
	third, err := newEventID()
	require.NoError(t, err)

	assert.Less(t, first, second)
	assert.Less(t, second, third)
}

type fakeRecorder struct {
	events        []click.Click
	contextErrors []error
	err           error
}

func (recorder *fakeRecorder) Record(ctx context.Context, event click.Click) error {
	recorder.contextErrors = append(recorder.contextErrors, ctx.Err())
	recorder.events = append(recorder.events, event)

	return recorder.err
}

func newTestService(recorder click.Recorder, newID func() (string, error)) (*Service, *observer.ObservedLogs) {
	core, logs := observer.New(zap.ErrorLevel)
	now := func() time.Time { return testTime() }

	return newService(zap.New(core), recorder, now, newID), logs
}

// testTime is a non-UTC moment, so tests prove the conversion to UTC.
func testTime() time.Time {
	return time.Date(2026, 12, 4, 12, 0, 0, 0, time.FixedZone("EET", 2*60*60))
}

func fixedIDGenerator(id string, err error) func() (string, error) {
	return func() (string, error) { return id, err }
}

func validCommand(target string) Command {
	return Command{
		AccountID:   "a1",
		ContactID:   "c2",
		EncodedLink: base64.RawURLEncoding.EncodeToString([]byte(target)),
		UserAgent:   "Mozilla/5.0",
		Referer:     "https://mail.example.com/",
	}
}
