package httpapi

import (
	"net/http"
	"sync/atomic"
)

// Readiness tells the load balancer whether this instance should receive traffic.
type Readiness struct {
	isShuttingDown atomic.Bool
}

// NewReadiness returns a Readiness that reports ready until SetNotReady is called.
func NewReadiness() *Readiness {
	return &Readiness{}
}

// SetNotReady makes /readyz answer 503 so the balancer stops sending traffic.
func (readiness *Readiness) SetNotReady() {
	readiness.isShuttingDown.Store(true)
}

func (readiness *Readiness) serveReady(writer http.ResponseWriter, _ *http.Request) {
	writer.Header().Set("Cache-Control", "no-store")

	if readiness.isShuttingDown.Load() {
		http.Error(writer, "shutting down", http.StatusServiceUnavailable)
		return
	}

	_, _ = writer.Write([]byte("ok"))
}

func serveHealthy(writer http.ResponseWriter, _ *http.Request) {
	writer.Header().Set("Cache-Control", "no-store")
	_, _ = writer.Write([]byte("ok"))
}
