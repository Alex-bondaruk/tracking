// Package server runs an HTTP server and stops it gracefully.
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"go.uber.org/zap"
)

// Readiness is switched to "not ready" when shutdown starts.
type Readiness interface {
	SetNotReady()
}

// Options controls the shutdown sequence.
type Options struct {
	// DrainDelay is how long the server keeps serving after it reports not ready.
	DrainDelay time.Duration
	// ShutdownTimeout limits how long running requests may take to finish.
	ShutdownTimeout time.Duration
}

// Run serves on listener until ctx ends, then drains and shuts down.
func Run(
	ctx context.Context,
	logger *zap.Logger,
	httpServer *http.Server,
	listener net.Listener,
	readiness Readiness,
	options Options,
) error {
	serveResult := make(chan error, 1)
	go func() { serveResult <- httpServer.Serve(listener) }()

	select {
	case err := <-serveResult:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}

	logger.Info("shutdown started", zap.Duration("drain_delay", options.DrainDelay))
	readiness.SetNotReady()
	time.Sleep(options.DrainDelay)

	// The signal context is already cancelled, so the shutdown deadline must not inherit it.
	shutdownContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), options.ShutdownTimeout)
	defer cancel()

	err := httpServer.Shutdown(shutdownContext)
	if err != nil {
		return errors.Join(fmt.Errorf("shutdown: %w", err), httpServer.Close())
	}

	err = <-serveResult
	if !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}

	return nil
}
