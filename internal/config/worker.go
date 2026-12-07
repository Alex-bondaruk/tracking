package config

import (
	"errors"
	"fmt"
	"time"
)

const (
	workerRabbitMQURLEnv        = "WORKER_RABBITMQ_URL"
	workerRabbitMQQueueEnv      = "WORKER_RABBITMQ_QUEUE"
	workerClickHouseAddrEnv     = "WORKER_CLICKHOUSE_ADDR"
	workerClickHouseDatabaseEnv = "WORKER_CLICKHOUSE_DATABASE"
	workerClickHouseUserEnv     = "WORKER_CLICKHOUSE_USER"
	workerClickHousePasswordEnv = "WORKER_CLICKHOUSE_PASSWORD" // #nosec G101 -- name of an environment variable, not a credential
	workerBatchSizeEnv          = "WORKER_BATCH_SIZE"
	workerFlushIntervalEnv      = "WORKER_FLUSH_INTERVAL"
	workerShutdownTimeoutEnv    = "WORKER_SHUTDOWN_TIMEOUT"

	defaultWorkerQueue           = "clicks"
	defaultClickHouseAddr        = "127.0.0.1:9000"
	defaultClickHouseDatabase    = "default"
	defaultClickHouseUser        = "default"
	defaultWorkerBatchSize       = 5000
	defaultWorkerFlushInterval   = 2 * time.Second
	defaultWorkerShutdownTimeout = 15 * time.Second

	// maxWorkerBatchSize keeps the queue prefetch (twice the batch) within the AMQP limit of 65535.
	maxWorkerBatchSize = 30000
)

var (
	errMissingSetting = errors.New("setting is required")
	errTooLarge       = errors.New("value is too large")
)

// WorkerConfig holds the worker settings.
type WorkerConfig struct {
	RabbitMQURL        string
	RabbitMQQueue      string
	ClickHouseAddr     string
	ClickHouseDatabase string
	ClickHouseUser     string
	// ClickHousePassword is a secret and must never be logged.
	ClickHousePassword string
	BatchSize          int
	FlushInterval      time.Duration
	ShutdownTimeout    time.Duration
}

// LoadWorker reads the worker settings through getenv; the RabbitMQ URL is required.
func LoadWorker(getenv func(string) string) (WorkerConfig, error) {
	config := WorkerConfig{
		RabbitMQURL:        getenv(workerRabbitMQURLEnv),
		RabbitMQQueue:      textSetting(getenv, workerRabbitMQQueueEnv, defaultWorkerQueue),
		ClickHouseAddr:     textSetting(getenv, workerClickHouseAddrEnv, defaultClickHouseAddr),
		ClickHouseDatabase: textSetting(getenv, workerClickHouseDatabaseEnv, defaultClickHouseDatabase),
		ClickHouseUser:     textSetting(getenv, workerClickHouseUserEnv, defaultClickHouseUser),
		ClickHousePassword: getenv(workerClickHousePasswordEnv),
	}

	if config.RabbitMQURL == "" {
		return WorkerConfig{}, fmt.Errorf("%s: %w", workerRabbitMQURLEnv, errMissingSetting)
	}

	err := checkBrokerURL(workerRabbitMQURLEnv, config.RabbitMQURL)
	if err != nil {
		return WorkerConfig{}, err
	}

	config.BatchSize, err = positiveIntSetting(getenv, workerBatchSizeEnv, defaultWorkerBatchSize)
	if err != nil {
		return WorkerConfig{}, err
	}
	if config.BatchSize > maxWorkerBatchSize {
		return WorkerConfig{}, fmt.Errorf("%s: %w (max %d)", workerBatchSizeEnv, errTooLarge, maxWorkerBatchSize)
	}

	config.FlushInterval, err = durationSetting(getenv, workerFlushIntervalEnv, defaultWorkerFlushInterval)
	if err != nil {
		return WorkerConfig{}, err
	}

	config.ShutdownTimeout, err = durationSetting(getenv, workerShutdownTimeoutEnv, defaultWorkerShutdownTimeout)
	if err != nil {
		return WorkerConfig{}, err
	}

	return config, nil
}
