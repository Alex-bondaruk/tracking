// Tracker accepts clicks on /click, answers with a redirect and queues an event.
package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"clicktracker/internal/adapter/in/httpapi"
	"clicktracker/internal/adapter/out/logrecorder"
	"clicktracker/internal/adapter/out/rabbitrecorder"
	"clicktracker/internal/app/tracking"
	"clicktracker/internal/click"
	"clicktracker/internal/config"
	"clicktracker/internal/server"
)

const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 60 * time.Second
	maxHeaderBytes    = 16 << 10
)

func main() {
	os.Exit(run())
}

func run() int {
	logger, err := zap.NewProduction()
	if err != nil {
		fmt.Fprintf(os.Stderr, "create logger: %v\n", err)
		return 1
	}
	defer func() { _ = logger.Sync() }()

	settings, err := config.LoadTracker(os.Getenv)
	if err != nil {
		logger.Error("load config", zap.Error(err))
		return 1
	}

	eventLogger, err := newEventLogger()
	if err != nil {
		logger.Error("create event logger", zap.Error(err))
		return 1
	}
	defer func() { _ = eventLogger.Sync() }()

	recorder, closeRecorder := newRecorder(logger, eventLogger, settings)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", settings.ListenAddress)
	if err != nil {
		logger.Error("listen", zap.String("address", settings.ListenAddress), zap.Error(err))
		flushRecorder(logger, closeRecorder, settings.ShutdownTimeout)

		return 1
	}

	readiness := httpapi.NewReadiness()
	service := tracking.NewService(logger, recorder)
	httpServer := &http.Server{
		Handler:           httpapi.NewHandler(logger, service, readiness),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
	}

	logger.Info("tracker listening", zap.String("address", listener.Addr().String()))

	// The buffer is flushed only after the server stops, so no click can arrive behind the flush.
	options := server.Options{DrainDelay: settings.DrainDelay, ShutdownTimeout: settings.ShutdownTimeout}
	serveError := server.Run(ctx, logger, httpServer, listener, readiness, options)
	isFlushed := flushRecorder(logger, closeRecorder, settings.ShutdownTimeout)

	if serveError != nil {
		logger.Error("tracker stopped", zap.Error(serveError))
		return 1
	}
	if !isFlushed {
		return 1
	}

	logger.Info("tracker stopped")

	return 0
}

// newRecorder picks RabbitMQ when configured and falls back to log lines for development.
func newRecorder(
	logger *zap.Logger,
	eventLogger *zap.Logger,
	settings config.TrackerConfig,
) (click.Recorder, func(context.Context) error) {
	if settings.RabbitMQURL == "" {
		logger.Info("clicks are written to the log; set TRACKER_RABBITMQ_URL to use RabbitMQ")

		return logrecorder.New(eventLogger), func(context.Context) error { return nil }
	}

	broker := rabbitrecorder.NewAMQPBroker(settings.RabbitMQURL, settings.RabbitMQQueue)

	logger.Info("clicks are published to RabbitMQ", zap.String("queue", settings.RabbitMQQueue))
	recorder := rabbitrecorder.New(logger, broker, rabbitrecorder.DefaultOptions(settings.BufferSize))

	return recorder, recorder.Close
}

// flushRecorder publishes buffered clicks before exit and reports whether none were lost.
func flushRecorder(logger *zap.Logger, closeRecorder func(context.Context) error, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	err := closeRecorder(ctx)
	if err != nil {
		logger.Error("flush clicks", zap.Error(err))
		return false
	}

	return true
}

// newEventLogger returns a production logger without sampling, which would drop repeated click lines.
func newEventLogger() (*zap.Logger, error) {
	loggerConfig := zap.NewProductionConfig()
	loggerConfig.Sampling = nil

	return loggerConfig.Build()
}
