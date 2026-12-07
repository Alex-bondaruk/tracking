package server

import (
	"context"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

const testTimeout = 5 * time.Second

func TestRun_ServesUntilCancelledThenStopsCleanly(t *testing.T) {
	running := startServer(t, http.NewServeMux(), Options{DrainDelay: time.Millisecond, ShutdownTimeout: testTimeout})

	statusBefore := statusOf(t, running.url+"/ping")
	running.cancel()
	err := running.waitForExit(t)

	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, statusBefore)
	assert.True(t, running.readiness.isNotReady.Load())
}

func TestRun_KeepsServingDuringDrainAfterReportingNotReady(t *testing.T) {
	running := startServer(t, http.NewServeMux(), Options{DrainDelay: 500 * time.Millisecond, ShutdownTimeout: testTimeout})

	running.cancel()
	require.Eventually(t, running.readiness.isNotReady.Load, testTimeout, time.Millisecond)
	statusDuringDrain := statusOf(t, running.url+"/ping")

	assert.Equal(t, http.StatusOK, statusDuringDrain)
	require.NoError(t, running.waitForExit(t))
}

func TestRun_FinishesRunningRequestBeforeExit(t *testing.T) {
	started := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/slow", func(writer http.ResponseWriter, _ *http.Request) {
		close(started)
		time.Sleep(300 * time.Millisecond)
		_, _ = writer.Write([]byte("done"))
	})
	running := startServer(t, mux, Options{DrainDelay: time.Millisecond, ShutdownTimeout: testTimeout})
	slowStatus := make(chan int, 1)
	go func() {
		status, _ := tryStatusOf(t.Context(), running.url+"/slow")
		slowStatus <- status
	}()
	<-started

	running.cancel()
	err := running.waitForExit(t)

	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, <-slowStatus)
}

func TestRun_RefusesConnectionsAfterExit(t *testing.T) {
	running := startServer(t, http.NewServeMux(), Options{DrainDelay: time.Millisecond, ShutdownTimeout: testTimeout})
	running.cancel()
	require.NoError(t, running.waitForExit(t))

	_, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", running.address)

	require.Error(t, err)
}

func TestRun_ReturnsErrorWhenRequestOutlivesShutdownTimeout(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	mux := http.NewServeMux()
	mux.HandleFunc("/hang", func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	})
	running := startServer(t, mux, Options{DrainDelay: time.Millisecond, ShutdownTimeout: 100 * time.Millisecond})
	clientResult := make(chan error, 1)
	go func() {
		_, err := tryStatusOf(t.Context(), running.url+"/hang")
		clientResult <- err
	}()
	<-started

	running.cancel()
	err := running.waitForExit(t)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	select {
	case clientErr := <-clientResult:
		require.Error(t, clientErr)
	case <-time.After(time.Second):
		require.FailNow(t, "hanging connection was not closed by the server")
	}
}

func TestRun_ReturnsErrorWhenServingFails(t *testing.T) {
	listener := newListener(t)
	require.NoError(t, listener.Close())
	readiness := &fakeReadiness{}

	err := Run(t.Context(), zap.NewNop(), &http.Server{Handler: http.NewServeMux()}, listener, readiness,
		Options{DrainDelay: time.Millisecond, ShutdownTimeout: testTimeout})

	require.ErrorContains(t, err, "serve")
	assert.False(t, readiness.isNotReady.Load())
}

type runningServer struct {
	address   string
	url       string
	cancel    context.CancelFunc
	result    chan error
	readiness *fakeReadiness
}

func (running *runningServer) waitForExit(t *testing.T) error {
	t.Helper()

	select {
	case err := <-running.result:
		return err
	case <-time.After(testTimeout):
		require.FailNow(t, "server did not exit in time")
		return nil
	}
}

type fakeReadiness struct {
	isNotReady atomic.Bool
}

func (readiness *fakeReadiness) SetNotReady() {
	readiness.isNotReady.Store(true)
}

func startServer(t *testing.T, mux *http.ServeMux, options Options) *runningServer {
	t.Helper()

	mux.HandleFunc("/ping", func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write([]byte("pong")) })
	listener := newListener(t)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	running := &runningServer{
		address:   listener.Addr().String(),
		url:       "http://" + listener.Addr().String(),
		cancel:    cancel,
		result:    make(chan error, 1),
		readiness: &fakeReadiness{},
	}
	go func() {
		running.result <- Run(ctx, zap.NewNop(), &http.Server{Handler: mux}, listener, running.readiness, options)
	}()

	return running
}

func newListener(t *testing.T) net.Listener {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	return listener
}

func statusOf(t *testing.T, address string) int {
	t.Helper()

	status, err := tryStatusOf(t.Context(), address)
	require.NoError(t, err)

	return status
}

func tryStatusOf(ctx context.Context, address string) (int, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return 0, err
	}

	response, err := (&http.Client{Timeout: testTimeout}).Do(request)
	if err != nil {
		return 0, err
	}
	defer func() { _ = response.Body.Close() }()

	return response.StatusCode, nil
}
