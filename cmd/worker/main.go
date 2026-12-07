// Worker reads click events from the queue and writes them to ClickHouse.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"clicktracker/internal/adapter/in/rabbitconsumer"
	"clicktracker/internal/adapter/out/clickhousestore"
	"clicktracker/internal/app/ingest"
	"clicktracker/internal/config"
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

	settings, err := config.LoadWorker(os.Getenv)
	if err != nil {
		logger.Error("load config", zap.Error(err))
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := clickhousestore.Open(ctx, clickhousestore.Options{
		Address:  settings.ClickHouseAddr,
		Database: settings.ClickHouseDatabase,
		Username: settings.ClickHouseUser,
		Password: settings.ClickHousePassword,
	})
	if err != nil {
		logger.Error("connect to clickhouse", zap.String("address", settings.ClickHouseAddr), zap.Error(err))
		return 1
	}
	defer func() { _ = store.Close() }()

	err = store.EnsureSchema(ctx)
	if err != nil {
		logger.Error("prepare clickhouse schema", zap.Error(err))
		return 1
	}

	consumer := rabbitconsumer.New(
		logger, settings.RabbitMQURL, settings.RabbitMQQueue,
		rabbitconsumer.DefaultOptions(settings.BatchSize, settings.FlushInterval),
	)
	defer consumer.Close()

	service := ingest.NewService(logger, consumer, store, ingest.DefaultOptions())

	hardContext, release := shutdownDeadline(ctx, logger, settings.ShutdownTimeout)
	defer release()

	logger.Info("worker started",
		zap.String("queue", settings.RabbitMQQueue),
		zap.String("clickhouse", settings.ClickHouseAddr),
		zap.Int("batch_size", settings.BatchSize),
		zap.Duration("flush_interval", settings.FlushInterval),
	)

	err = service.Run(ctx, hardContext)
	if err != nil {
		logger.Error("worker stopped; unsaved clicks stay in the queue", zap.Error(err))
		return 1
	}

	logger.Info("worker stopped")

	return 0
}

// shutdownDeadline returns a context that ends ShutdownTimeout after ctx does,
// so a save that never succeeds cannot block the exit; release must be called when done.
func shutdownDeadline(ctx context.Context, logger *zap.Logger, timeout time.Duration) (context.Context, func()) {
	hardContext, abort := context.WithCancel(context.WithoutCancel(ctx))
	stopWatching := context.AfterFunc(ctx, func() {
		logger.Info("shutdown started", zap.Duration("timeout", timeout))
		time.AfterFunc(timeout, abort)
	})

	return hardContext, func() {
		stopWatching()
		abort()
	}
}
