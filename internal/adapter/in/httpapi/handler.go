// Package httpapi exposes the click tracking HTTP endpoint.
package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"

	"go.uber.org/zap"

	"clicktracker/internal/app/tracking"
)

const (
	parameterAccount = "account"
	parameterContact = "contact"
	parameterLink    = "link"
	parameterChannel = "ch"
	parameterMessage = "msg"

	maxIdentifierLength  = 64
	maxChannelLength     = 32
	maxLoggedQueryLength = 200
	maxUserAgentLength   = 512
	maxRefererLength     = 2048
)

var tokenPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

var (
	errInvalidQuery       = errors.New("invalid query")
	errMissingParameter   = errors.New("missing parameter")
	errDuplicateParameter = errors.New("duplicate parameter")
	errInvalidIdentifier  = errors.New("invalid identifier")
)

type clickParameters struct {
	account string
	contact string
	link    string
	channel string
	message string

	// ignoredOptional lists optional parameters present but unusable; they do not fail the request.
	ignoredOptional []string
}

// ClickTracker is the use case the handler calls for every valid request.
type ClickTracker interface {
	TrackClick(ctx context.Context, command tracking.Command) (*url.URL, error)
}

type clickHandler struct {
	logger  *zap.Logger
	tracker ClickTracker
}

// NewHandler returns the HTTP handler serving GET /click and the health endpoints.
func NewHandler(logger *zap.Logger, tracker ClickTracker, readiness *Readiness) http.Handler {
	handler := &clickHandler{logger: logger, tracker: tracker}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /click", handler.serveClick)
	mux.HandleFunc("GET /healthz", serveHealthy)
	mux.HandleFunc("GET /readyz", readiness.serveReady)

	return mux
}

func (handler *clickHandler) serveClick(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("Cache-Control", "no-store")

	parameters, err := parseClickParameters(request.URL.RawQuery)
	if err != nil {
		handler.reject(writer, request, err)
		return
	}

	for _, name := range parameters.ignoredOptional {
		handler.logger.Warn("optional parameter ignored", zap.String("parameter", name))
	}

	command := tracking.Command{
		AccountID:   parameters.account,
		ContactID:   parameters.contact,
		Channel:     parameters.channel,
		MessageID:   parameters.message,
		EncodedLink: parameters.link,
		UserAgent:   truncate(request.UserAgent(), maxUserAgentLength),
		Referer:     truncate(request.Referer(), maxRefererLength),
	}

	target, err := handler.tracker.TrackClick(request.Context(), command)
	if err != nil {
		handler.fail(writer, request, err)
		return
	}

	http.Redirect(writer, request, target.String(), http.StatusFound)
}

// fail maps use case errors to a status: a bad link is the client's fault, anything else is ours.
func (handler *clickHandler) fail(writer http.ResponseWriter, request *http.Request, reason error) {
	if errors.Is(reason, tracking.ErrInvalidLink) {
		handler.reject(writer, request, reason)
		return
	}

	handler.logger.Error("track click failed", zap.Error(reason))
	http.Error(writer, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
}

// reject answers 400 and logs the reason so operators notice broken links.
func (handler *clickHandler) reject(writer http.ResponseWriter, request *http.Request, reason error) {
	handler.logger.Warn("click request rejected",
		zap.Error(reason),
		zap.String("query", truncate(request.URL.RawQuery, maxLoggedQueryLength)),
	)

	http.Error(writer, http.StatusText(http.StatusBadRequest), http.StatusBadRequest)
}

func parseClickParameters(rawQuery string) (clickParameters, error) {
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return clickParameters{}, fmt.Errorf("%w: %w", errInvalidQuery, err)
	}

	account, err := identifierParameter(query, parameterAccount)
	if err != nil {
		return clickParameters{}, err
	}

	contact, err := identifierParameter(query, parameterContact)
	if err != nil {
		return clickParameters{}, err
	}

	encodedLink, err := singleValue(query, parameterLink)
	if err != nil {
		return clickParameters{}, err
	}

	parameters := clickParameters{account: account, contact: contact, link: encodedLink}

	channel, isChannelIgnored := optionalParameter(query, parameterChannel, maxChannelLength)
	parameters.channel = strings.ToLower(channel)
	if isChannelIgnored {
		parameters.ignoredOptional = append(parameters.ignoredOptional, parameterChannel)
	}

	message, isMessageIgnored := optionalParameter(query, parameterMessage, maxIdentifierLength)
	parameters.message = message
	if isMessageIgnored {
		parameters.ignoredOptional = append(parameters.ignoredOptional, parameterMessage)
	}

	return parameters, nil
}

// optionalParameter returns the value, or "" and true when the parameter is present but unusable.
func optionalParameter(query url.Values, name string, maxLength int) (string, bool) {
	values := query[name]

	switch {
	case len(values) == 0:
		return "", false
	case len(values) > 1:
		return "", true
	}

	if !isValidToken(values[0], maxLength) {
		return "", true
	}

	return values[0], false
}

func identifierParameter(query url.Values, name string) (string, error) {
	value, err := singleValue(query, name)
	if err != nil {
		return "", err
	}
	if !isValidToken(value, maxIdentifierLength) {
		return "", fmt.Errorf("%w: %s", errInvalidIdentifier, name)
	}

	return value, nil
}

// singleValue returns the only value of a parameter; repeated parameters are ambiguous.
func singleValue(query url.Values, name string) (string, error) {
	values := query[name]

	switch len(values) {
	case 0:
		return "", fmt.Errorf("%w: %s", errMissingParameter, name)
	case 1:
		return values[0], nil
	default:
		return "", fmt.Errorf("%w: %s", errDuplicateParameter, name)
	}
}

// isValidToken accepts 1 to maxLength letters, digits, '_' and '-' (covers UUIDs and numeric IDs).
func isValidToken(value string, maxLength int) bool {
	return len(value) <= maxLength && tokenPattern.MatchString(value)
}

// truncate cuts text to at most maxLength bytes without splitting a UTF-8 character.
func truncate(text string, maxLength int) string {
	if len(text) <= maxLength {
		return text
	}

	cut := maxLength
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}

	return text[:cut]
}
