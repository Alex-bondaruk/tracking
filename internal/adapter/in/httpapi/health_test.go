package httpapi

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

func TestHealthz_AlwaysOK(t *testing.T) {
	readiness := NewReadiness()
	handler := newHealthHandler(readiness)
	readiness.SetNotReady()

	response := serve(t, handler, http.MethodGet, "/healthz")

	assert.Equal(t, http.StatusOK, response.Code)
	assert.Equal(t, "ok", response.Body.String())
	assert.Equal(t, "no-store", response.Header().Get("Cache-Control"))
}

func TestReadyz_ReadyUntilMarkedNotReady(t *testing.T) {
	readiness := NewReadiness()
	handler := newHealthHandler(readiness)

	before := serve(t, handler, http.MethodGet, "/readyz")
	readiness.SetNotReady()
	after := serve(t, handler, http.MethodGet, "/readyz")

	assert.Equal(t, http.StatusOK, before.Code)
	assert.Equal(t, "ok", before.Body.String())
	assert.Equal(t, http.StatusServiceUnavailable, after.Code)
	assert.Contains(t, after.Body.String(), "shutting down")
	assert.Equal(t, "no-store", after.Header().Get("Cache-Control"))
}

func TestHealthEndpoints_RejectOtherMethods(t *testing.T) {
	handler := newHealthHandler(NewReadiness())

	for _, path := range []string{"/healthz", "/readyz"} {
		t.Run(path, func(t *testing.T) {
			response := serve(t, handler, http.MethodPost, path)

			assert.Equal(t, http.StatusMethodNotAllowed, response.Code)
		})
	}
}

func newHealthHandler(readiness *Readiness) http.Handler {
	return NewHandler(zap.NewNop(), &fakeTracker{}, readiness)
}
