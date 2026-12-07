// Package tracking holds the use case of following a tracking link.
package tracking

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"clicktracker/internal/app/link"
	"clicktracker/internal/click"
)

// ErrInvalidLink means the encoded target link cannot be used.
var ErrInvalidLink = errors.New("invalid link")

// Command carries the data of one click; adapters limit header lengths before filling it.
type Command struct {
	AccountID   string
	ContactID   string
	Channel     string
	MessageID   string
	EncodedLink string
	UserAgent   string
	Referer     string
}

// Service decodes the target, records the click and returns where to redirect.
type Service struct {
	logger   *zap.Logger
	recorder click.Recorder
	now      func() time.Time
	newID    func() (string, error)
}

// NewService returns a Service using the real clock and UUIDv7 identifiers.
func NewService(logger *zap.Logger, recorder click.Recorder) *Service {
	return newService(logger, recorder, time.Now, newEventID)
}

func newService(
	logger *zap.Logger,
	recorder click.Recorder,
	now func() time.Time,
	newID func() (string, error),
) *Service {
	return &Service{logger: logger, recorder: recorder, now: now, newID: newID}
}

// TrackClick returns the redirect target; a recording failure never fails the call.
func (service *Service) TrackClick(ctx context.Context, command Command) (*url.URL, error) {
	target, err := link.Decode(command.EncodedLink)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidLink, err)
	}

	service.record(ctx, command, target)

	return target, nil
}

func (service *Service) record(ctx context.Context, command Command, target *url.URL) {
	id, err := service.newID()
	if err != nil {
		service.logger.Error("generate click id", zap.Error(err))
		return
	}

	channel := command.Channel
	if channel == "" {
		channel = click.ChannelUnknown
	}

	event := click.Click{
		ID:         id,
		OccurredAt: service.now().UTC(),
		AccountID:  command.AccountID,
		ContactID:  command.ContactID,
		Channel:    channel,
		MessageID:  command.MessageID,
		TargetURL:  target.String(),
		TargetHost: strings.ToLower(target.Hostname()),
		UserAgent:  command.UserAgent,
		Referer:    command.Referer,
	}

	// The browser often drops the connection right after the redirect; recording must still finish.
	err = service.recorder.Record(context.WithoutCancel(ctx), event)
	if err != nil {
		service.logger.Error("record click", zap.String("event_id", id), zap.Error(err))
	}
}

func newEventID() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("new uuid v7: %w", err)
	}

	return id.String(), nil
}
