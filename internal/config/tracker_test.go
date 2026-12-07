package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadTracker_UsesDefaults(t *testing.T) {
	config, err := LoadTracker(environment(nil))

	require.NoError(t, err)
	assert.Equal(t, TrackerConfig{
		ListenAddress:   ":8080",
		DrainDelay:      5 * time.Second,
		ShutdownTimeout: 15 * time.Second,
		RabbitMQQueue:   "clicks",
		BufferSize:      10000,
	}, config)
}

func TestLoadTracker_OverridesDefaults(t *testing.T) {
	config, err := LoadTracker(environment(map[string]string{
		"TRACKER_ADDR":             "127.0.0.1:9000",
		"TRACKER_DRAIN_DELAY":      "500ms",
		"TRACKER_SHUTDOWN_TIMEOUT": "1m",
		"TRACKER_RABBITMQ_URL":     "amqp://guest:guest@localhost:5672/",
		"TRACKER_RABBITMQ_QUEUE":   "clicks-test",
		"TRACKER_BUFFER_SIZE":      "250",
	}))

	require.NoError(t, err)
	assert.Equal(t, TrackerConfig{
		ListenAddress:   "127.0.0.1:9000",
		DrainDelay:      500 * time.Millisecond,
		ShutdownTimeout: time.Minute,
		RabbitMQURL:     "amqp://guest:guest@localhost:5672/",
		RabbitMQQueue:   "clicks-test",
		BufferSize:      250,
	}, config)
}

func TestLoadTracker_RejectsInvalidValues(t *testing.T) {
	testCases := []struct {
		name      string
		variables map[string]string
		wantError string
	}{
		{"url wrong scheme", map[string]string{"TRACKER_RABBITMQ_URL": "http://tracker:s3cret@rabbit.internal/"}, "TRACKER_RABBITMQ_URL: value is not a valid amqp or amqps url"},
		{"url without host", map[string]string{"TRACKER_RABBITMQ_URL": "amqp://"}, "TRACKER_RABBITMQ_URL: value is not a valid amqp or amqps url"},
		{"url not parsable", map[string]string{"TRACKER_RABBITMQ_URL": "amqp://tracker:s3cret@host:bad/"}, "TRACKER_RABBITMQ_URL: value is not a valid amqp or amqps url"},
		{"drain not a duration", map[string]string{"TRACKER_DRAIN_DELAY": "soon"}, "TRACKER_DRAIN_DELAY"},
		{"drain without unit", map[string]string{"TRACKER_DRAIN_DELAY": "5"}, "TRACKER_DRAIN_DELAY"},
		{"drain zero", map[string]string{"TRACKER_DRAIN_DELAY": "0s"}, "TRACKER_DRAIN_DELAY: value must be positive"},
		{"drain negative", map[string]string{"TRACKER_DRAIN_DELAY": "-1s"}, "TRACKER_DRAIN_DELAY: value must be positive"},
		{"shutdown not a duration", map[string]string{"TRACKER_SHUTDOWN_TIMEOUT": "x"}, "TRACKER_SHUTDOWN_TIMEOUT"},
		{"shutdown zero", map[string]string{"TRACKER_SHUTDOWN_TIMEOUT": "0s"}, "TRACKER_SHUTDOWN_TIMEOUT: value must be positive"},
		{"shutdown negative", map[string]string{"TRACKER_SHUTDOWN_TIMEOUT": "-5m"}, "TRACKER_SHUTDOWN_TIMEOUT: value must be positive"},
		{"buffer not a number", map[string]string{"TRACKER_BUFFER_SIZE": "many"}, "TRACKER_BUFFER_SIZE"},
		{"buffer zero", map[string]string{"TRACKER_BUFFER_SIZE": "0"}, "TRACKER_BUFFER_SIZE: value must be positive"},
		{"buffer negative", map[string]string{"TRACKER_BUFFER_SIZE": "-10"}, "TRACKER_BUFFER_SIZE: value must be positive"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			config, err := LoadTracker(environment(testCase.variables))

			require.Error(t, err)
			assert.Contains(t, err.Error(), testCase.wantError)
			assert.Equal(t, TrackerConfig{}, config)
		})
	}
}

func TestLoadTracker_InvalidBrokerURLErrorHidesPassword(t *testing.T) {
	_, err := LoadTracker(environment(map[string]string{"TRACKER_RABBITMQ_URL": "amqp://tracker:s3cret@host:bad/"}))

	require.ErrorIs(t, err, errInvalidBrokerURL)
	assert.NotContains(t, err.Error(), "s3cret")
}

func environment(variables map[string]string) func(string) string {
	return func(name string) string { return variables[name] }
}
