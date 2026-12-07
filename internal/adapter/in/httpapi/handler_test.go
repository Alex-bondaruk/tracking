package httpapi

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"clicktracker/internal/app/tracking"
	"clicktracker/internal/click"
)

const (
	targetText      = "https://some-business.com/my-awesome-product"
	rejectedMessage = "click request rejected"
)

func TestClick_RedirectsToTarget(t *testing.T) {
	handler, logs := newTestHandler()

	response := serve(t, handler, http.MethodGet, clickPath("a1", "c2", encodeLink(targetText)))

	assert.Equal(t, http.StatusFound, response.Code)
	assert.Equal(t, targetText, response.Header().Get("Location"))
	assert.Equal(t, "no-store", response.Header().Get("Cache-Control"))
	assert.Equal(t, 0, logs.Len())
}

func TestClick_HeadRequestRedirectsWithoutBody(t *testing.T) {
	handler, _ := newTestHandler()

	response := serve(t, handler, http.MethodHead, clickPath("a1", "c2", encodeLink(targetText)))

	assert.Equal(t, http.StatusFound, response.Code)
	assert.Equal(t, targetText, response.Header().Get("Location"))
	assert.Empty(t, response.Body.String())
}

func TestClick_AcceptsIdentifierFormats(t *testing.T) {
	identifiers := map[string]string{
		"short":   "a1",
		"uuid":    "0194f3a2-7c1e-7d3b-9a4e-5b6c7d8e9f01",
		"numeric": "1234567890",
		"symbols": "Acc_01-X",
		"maximum": strings.Repeat("a", maxIdentifierLength),
	}

	for name, identifier := range identifiers {
		t.Run(name, func(t *testing.T) {
			handler, _ := newTestHandler()

			response := serve(t, handler, http.MethodGet, clickPath(identifier, identifier, encodeLink(targetText)))

			assert.Equal(t, http.StatusFound, response.Code)
		})
	}
}

func TestClick_RejectsInvalidRequests(t *testing.T) {
	validLink := encodeLink(targetText)
	testCases := []struct {
		name       string
		path       string
		wantReason string
	}{
		{"missing account", "/click?contact=c2&link=" + validLink, "missing parameter: account"},
		{"missing contact", "/click?account=a1&link=" + validLink, "missing parameter: contact"},
		{"missing link", "/click?account=a1&contact=c2", "missing parameter: link"},
		{"empty account", clickPath("", "c2", validLink), "invalid identifier: account"},
		{"account with space", clickPath("a 1", "c2", validLink), "invalid identifier: account"},
		{"account with slash", clickPath("a/1", "c2", validLink), "invalid identifier: account"},
		{"account with unicode", clickPath("а1", "c2", validLink), "invalid identifier: account"},
		{"account too long", clickPath(strings.Repeat("a", maxIdentifierLength+1), "c2", validLink), "invalid identifier: account"},
		{"contact with dot", clickPath("a1", "c.2", validLink), "invalid identifier: contact"},
		{"duplicate account", "/click?account=a1&account=a2&contact=c2&link=" + validLink, "duplicate parameter: account"},
		{"duplicate link", "/click?account=a1&contact=c2&link=" + validLink + "&link=" + validLink, "duplicate parameter: link"},
		{"malformed escape", "/click?account=a1&contact=%zz&link=" + validLink, "invalid query"},
		{"semicolon separator", "/click?account=a1;contact=c2&link=" + validLink, "invalid query"},
		{"empty link", clickPath("a1", "c2", ""), "invalid link: link is empty"},
		{"link not base64", clickPath("a1", "c2", "!!!"), "invalid link: link is not valid base64"},
		{"link with javascript scheme", clickPath("a1", "c2", encodeLink("javascript:alert(1)")), "invalid link: link scheme must be http or https"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			handler, logs := newTestHandler()

			response := serve(t, handler, http.MethodGet, testCase.path)

			assert.Equal(t, http.StatusBadRequest, response.Code)
			assert.Empty(t, response.Header().Get("Location"))
			assert.Equal(t, "no-store", response.Header().Get("Cache-Control"))

			require.Equal(t, 1, logs.Len())
			entry := logs.All()[0]
			assert.Equal(t, rejectedMessage, entry.Message)
			assert.Contains(t, entry.ContextMap()["error"], testCase.wantReason)
		})
	}
}

func TestClick_RejectedRequestLogsTruncatedQuery(t *testing.T) {
	handler, logs := newTestHandler()

	serve(t, handler, http.MethodGet, clickPath("a1", "c2", strings.Repeat("A", 5000)))

	require.Equal(t, 1, logs.Len())
	query, isText := logs.All()[0].ContextMap()["query"].(string)
	require.True(t, isText)
	assert.Len(t, query, maxLoggedQueryLength)
}

func TestClick_UnsupportedMethods(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			handler, _ := newTestHandler()

			response := serve(t, handler, method, clickPath("a1", "c2", encodeLink(targetText)))

			assert.Equal(t, http.StatusMethodNotAllowed, response.Code)
			assert.Empty(t, response.Header().Get("Location"))
		})
	}
}

func TestClick_UnknownPath(t *testing.T) {
	handler, _ := newTestHandler()

	response := serve(t, handler, http.MethodGet, "/other")

	assert.Equal(t, http.StatusNotFound, response.Code)
}

func TestClick_EndToEnd(t *testing.T) {
	handler, _ := newTestHandler()
	server := httptest.NewServer(handler)
	defer server.Close()
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+clickPath("a1", "c2", encodeLink(targetText)), nil)
	require.NoError(t, err)

	response, err := client.Do(request)

	require.NoError(t, err)
	defer func() { assert.NoError(t, response.Body.Close()) }()
	assert.Equal(t, http.StatusFound, response.StatusCode)
	assert.Equal(t, targetText, response.Header.Get("Location"))
}

func TestClick_PassesRequestDetailsToTracker(t *testing.T) {
	tracker := &fakeTracker{}
	handler := newTrackerHandler(tracker)
	request := newRequest(t, http.MethodGet, clickPath("a1", "c2", encodeLink(targetText)))
	request.Header.Set("User-Agent", "Mozilla/5.0")
	request.Header.Set("Referer", "https://mail.example.com/")

	response := serveRequest(handler, request)

	assert.Equal(t, http.StatusFound, response.Code)
	assert.Equal(t, []tracking.Command{{
		AccountID:   "a1",
		ContactID:   "c2",
		EncodedLink: encodeLink(targetText),
		UserAgent:   "Mozilla/5.0",
		Referer:     "https://mail.example.com/",
	}}, tracker.commands)
}

func TestClick_PassesChannelAndMessage(t *testing.T) {
	testCases := []struct {
		name        string
		extraQuery  string
		wantChannel string
		wantMessage string
		wantIgnored []string
	}{
		{"both present", "&ch=email&msg=m-17", "email", "m-17", nil},
		{"channel normalized to lower case", "&ch=EMail", "email", "", nil},
		{"both absent", "", "", "", nil},
		{"channel with space", "&ch=e%20mail", "", "", []string{"ch"}},
		{"channel with slash", "&ch=a%2Fb", "", "", []string{"ch"}},
		{"channel with cyrillic", "&ch=%D0%BF%D0%BE%D1%88%D1%82%D0%B0", "", "", []string{"ch"}},
		{"channel too long", "&ch=" + strings.Repeat("a", 33), "", "", []string{"ch"}},
		{"channel at maximum", "&ch=" + strings.Repeat("a", 32), strings.Repeat("a", 32), "", nil},
		{"empty channel", "&ch=", "", "", []string{"ch"}},
		{"message with dot", "&msg=a.b", "", "", []string{"msg"}},
		{"message too long", "&msg=" + strings.Repeat("a", maxIdentifierLength+1), "", "", []string{"msg"}},
		{"message keeps case", "&msg=Msg_01-X", "", "Msg_01-X", nil},
		{"repeated channel", "&ch=a&ch=b", "", "", []string{"ch"}},
		{"repeated message", "&msg=a&msg=b", "", "", []string{"msg"}},
		{"both invalid", "&ch=a%20b&msg=a.b", "", "", []string{"ch", "msg"}},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			core, logs := observer.New(zap.WarnLevel)
			tracker := &fakeTracker{}
			handler := NewHandler(zap.New(core), tracker, NewReadiness())

			response := serve(t, handler, http.MethodGet, clickPath("a1", "c2", encodeLink(targetText))+testCase.extraQuery)

			assert.Equal(t, http.StatusFound, response.Code)
			require.Len(t, tracker.commands, 1)
			assert.Equal(t, testCase.wantChannel, tracker.commands[0].Channel)
			assert.Equal(t, testCase.wantMessage, tracker.commands[0].MessageID)
			assert.Equal(t, testCase.wantIgnored, ignoredParameters(logs))
		})
	}
}

func TestClick_TruncatesLongHeaders(t *testing.T) {
	tracker := &fakeTracker{}
	handler := newTrackerHandler(tracker)
	request := newRequest(t, http.MethodGet, clickPath("a1", "c2", encodeLink(targetText)))
	request.Header.Set("User-Agent", strings.Repeat("я", maxUserAgentLength))
	request.Header.Set("Referer", "https://x.example/"+strings.Repeat("a", 5000))

	serveRequest(handler, request)

	require.Len(t, tracker.commands, 1)
	command := tracker.commands[0]
	assert.LessOrEqual(t, len(command.UserAgent), maxUserAgentLength)
	assert.True(t, utf8.ValidString(command.UserAgent))
	assert.Len(t, command.Referer, maxRefererLength)
}

func TestClick_RejectedRequestDoesNotCallTracker(t *testing.T) {
	tracker := &fakeTracker{}
	handler := newTrackerHandler(tracker)

	response := serve(t, handler, http.MethodGet, "/click?account=a1")

	assert.Equal(t, http.StatusBadRequest, response.Code)
	assert.Empty(t, tracker.commands)
}

func TestClick_UnexpectedTrackerErrorReturns500(t *testing.T) {
	tracker := &fakeTracker{err: errors.New("boom")}
	handler := newTrackerHandler(tracker)

	response := serve(t, handler, http.MethodGet, clickPath("a1", "c2", encodeLink(targetText)))

	assert.Equal(t, http.StatusInternalServerError, response.Code)
	assert.Empty(t, response.Header().Get("Location"))
}

func TestTruncate(t *testing.T) {
	testCases := []struct {
		name      string
		text      string
		maxLength int
		want      string
	}{
		{"shorter than limit", "abc", 5, "abc"},
		{"equal to limit", "abc", 3, "abc"},
		{"ascii cut", "abcdef", 3, "abc"},
		{"cut on character boundary", "яя", 2, "я"},
		{"cut inside character backs off", "яя", 3, "я"},
		{"limit smaller than first character", "я", 1, ""},
		{"empty", "", 3, ""},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			assert.Equal(t, testCase.want, truncate(testCase.text, testCase.maxLength))
		})
	}
}

func FuzzTruncate(f *testing.F) {
	f.Add("hello", 3)
	f.Add("яяя", 3)
	f.Add("\xff\xfe", 1)

	f.Fuzz(func(t *testing.T, text string, maxLength int) {
		if maxLength < 0 || maxLength > 4096 {
			t.Skip()
		}

		result := truncate(text, maxLength)

		assert.LessOrEqual(t, len(result), maxLength)
		assert.True(t, strings.HasPrefix(text, result))
		if utf8.ValidString(text) {
			assert.True(t, utf8.ValidString(result))
		}
	})
}

func TestIsValidToken(t *testing.T) {
	testCases := map[string]bool{
		"a":                                      true,
		"A-z_0":                                  true,
		strings.Repeat("a", maxIdentifierLength): true,
		"":                                       false,
		strings.Repeat("a", maxIdentifierLength+1): false,
		"a b": false,
		"a.b": false,
		"a/b": false,
		"а":   false,
		"a\n": false,
	}

	for value, want := range testCases {
		assert.Equal(t, want, isValidToken(value, maxIdentifierLength), "value %q", value)
	}
}

func newTestHandler() (http.Handler, *observer.ObservedLogs) {
	core, logs := observer.New(zap.WarnLevel)
	logger := zap.New(core)

	return NewHandler(logger, tracking.NewService(logger, discardRecorder{}), NewReadiness()), logs
}

func ignoredParameters(logs *observer.ObservedLogs) []string {
	var names []string
	for _, entry := range logs.All() {
		if entry.Message != "optional parameter ignored" {
			continue
		}
		name, isText := entry.ContextMap()["parameter"].(string)
		if isText {
			names = append(names, name)
		}
	}

	return names
}

func newTrackerHandler(tracker ClickTracker) http.Handler {
	return NewHandler(zap.NewNop(), tracker, NewReadiness())
}

func serve(t *testing.T, handler http.Handler, method string, path string) *httptest.ResponseRecorder {
	t.Helper()

	return serveRequest(handler, newRequest(t, method, path))
}

func serveRequest(handler http.Handler, request *http.Request) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	return recorder
}

func newRequest(t *testing.T, method string, path string) *http.Request {
	t.Helper()

	return httptest.NewRequestWithContext(t.Context(), method, path, nil)
}

func clickPath(account string, contact string, encodedLink string) string {
	query := url.Values{"account": {account}, "contact": {contact}, "link": {encodedLink}}

	return "/click?" + query.Encode()
}

func encodeLink(text string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(text))
}

type fakeTracker struct {
	commands []tracking.Command
	err      error
}

func (tracker *fakeTracker) TrackClick(_ context.Context, command tracking.Command) (*url.URL, error) {
	tracker.commands = append(tracker.commands, command)
	if tracker.err != nil {
		return nil, tracker.err
	}

	return url.Parse(targetText)
}

type discardRecorder struct{}

func (discardRecorder) Record(context.Context, click.Click) error { return nil }
