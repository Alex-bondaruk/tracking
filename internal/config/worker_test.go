package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadWorker_UsesDefaults(t *testing.T) {
	config, err := LoadWorker(environment(map[string]string{"WORKER_RABBITMQ_URL": "amqp://localhost/"}))

	require.NoError(t, err)
	assert.Equal(t, WorkerConfig{
		RabbitMQURL:        "amqp://localhost/",
		RabbitMQQueue:      "clicks",
		ClickHouseAddr:     "127.0.0.1:9000",
		ClickHouseDatabase: "default",
		ClickHouseUser:     "default",
		BatchSize:          5000,
		FlushInterval:      2 * time.Second,
		ShutdownTimeout:    15 * time.Second,
	}, config)
}

func TestLoadWorker_OverridesDefaults(t *testing.T) {
	config, err := LoadWorker(environment(map[string]string{
		"WORKER_RABBITMQ_URL":        "amqp://rabbit/",
		"WORKER_RABBITMQ_QUEUE":      "clicks-test",
		"WORKER_CLICKHOUSE_ADDR":     "ch.internal:9000",
		"WORKER_CLICKHOUSE_DATABASE": "analytics",
		"WORKER_CLICKHOUSE_USER":     "worker",
		"WORKER_CLICKHOUSE_PASSWORD": "secret",
		"WORKER_BATCH_SIZE":          "100",
		"WORKER_FLUSH_INTERVAL":      "500ms",
		"WORKER_SHUTDOWN_TIMEOUT":    "1m",
	}))

	require.NoError(t, err)
	assert.Equal(t, WorkerConfig{
		RabbitMQURL:        "amqp://rabbit/",
		RabbitMQQueue:      "clicks-test",
		ClickHouseAddr:     "ch.internal:9000",
		ClickHouseDatabase: "analytics",
		ClickHouseUser:     "worker",
		ClickHousePassword: "secret",
		BatchSize:          100,
		FlushInterval:      500 * time.Millisecond,
		ShutdownTimeout:    time.Minute,
	}, config)
}

func TestLoadWorker_RejectsInvalidValues(t *testing.T) {
	testCases := []struct {
		name      string
		variables map[string]string
		wantError string
	}{
		{"missing url", map[string]string{}, "WORKER_RABBITMQ_URL: setting is required"},
		{"url wrong scheme", map[string]string{"WORKER_RABBITMQ_URL": "http://worker:s3cret@rabbit.internal/"}, "WORKER_RABBITMQ_URL: value is not a valid amqp or amqps url"},
		{"url without host", map[string]string{"WORKER_RABBITMQ_URL": "amqp://"}, "WORKER_RABBITMQ_URL: value is not a valid amqp or amqps url"},
		{"url not parsable", map[string]string{"WORKER_RABBITMQ_URL": "amqp://worker:s3cret@host:bad/"}, "WORKER_RABBITMQ_URL: value is not a valid amqp or amqps url"},
		{"batch not a number", withURL(map[string]string{"WORKER_BATCH_SIZE": "many"}), "WORKER_BATCH_SIZE"},
		{"batch zero", withURL(map[string]string{"WORKER_BATCH_SIZE": "0"}), "WORKER_BATCH_SIZE: value must be positive"},
		{"batch too large", withURL(map[string]string{"WORKER_BATCH_SIZE": "30001"}), "WORKER_BATCH_SIZE: value is too large"},
		{"flush not a duration", withURL(map[string]string{"WORKER_FLUSH_INTERVAL": "soon"}), "WORKER_FLUSH_INTERVAL"},
		{"flush zero", withURL(map[string]string{"WORKER_FLUSH_INTERVAL": "0s"}), "WORKER_FLUSH_INTERVAL: value must be positive"},
		{"shutdown negative", withURL(map[string]string{"WORKER_SHUTDOWN_TIMEOUT": "-1s"}), "WORKER_SHUTDOWN_TIMEOUT: value must be positive"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			config, err := LoadWorker(environment(testCase.variables))

			require.Error(t, err)
			assert.Contains(t, err.Error(), testCase.wantError)
			assert.Equal(t, WorkerConfig{}, config)
		})
	}
}

func TestLoadWorker_InvalidBrokerURLErrorHidesPassword(t *testing.T) {
	_, err := LoadWorker(environment(map[string]string{"WORKER_RABBITMQ_URL": "amqp://worker:s3cret@host:bad/"}))

	require.ErrorIs(t, err, errInvalidBrokerURL)
	assert.NotContains(t, err.Error(), "s3cret")
}

func TestLoadWorker_AcceptsMaximumBatchSize(t *testing.T) {
	config, err := LoadWorker(environment(map[string]string{
		"WORKER_RABBITMQ_URL": "amqp://localhost/",
		"WORKER_BATCH_SIZE":   "30000",
	}))

	require.NoError(t, err)
	assert.Equal(t, maxWorkerBatchSize, config.BatchSize)
}

func withURL(variables map[string]string) map[string]string {
	variables["WORKER_RABBITMQ_URL"] = "amqp://localhost/"

	return variables
}
