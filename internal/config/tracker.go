package config

import "time"

const (
	trackerListenAddressEnv   = "TRACKER_ADDR"
	trackerDrainDelayEnv      = "TRACKER_DRAIN_DELAY"
	trackerShutdownTimeoutEnv = "TRACKER_SHUTDOWN_TIMEOUT"
	trackerRabbitMQURLEnv     = "TRACKER_RABBITMQ_URL"
	trackerRabbitMQQueueEnv   = "TRACKER_RABBITMQ_QUEUE"
	trackerBufferSizeEnv      = "TRACKER_BUFFER_SIZE"

	defaultTrackerListenAddress   = ":8080"
	defaultTrackerDrainDelay      = 5 * time.Second
	defaultTrackerShutdownTimeout = 15 * time.Second
	defaultTrackerRabbitMQQueue   = "clicks"
	defaultTrackerBufferSize      = 10000
)

// TrackerConfig holds the tracker settings.
type TrackerConfig struct {
	ListenAddress   string
	DrainDelay      time.Duration
	ShutdownTimeout time.Duration

	// RabbitMQURL is empty when clicks should only be written to the log (development).
	RabbitMQURL   string
	RabbitMQQueue string
	BufferSize    int
}

// LoadTracker reads the settings through getenv and falls back to defaults for unset variables.
func LoadTracker(getenv func(string) string) (TrackerConfig, error) {
	config := TrackerConfig{
		ListenAddress: textSetting(getenv, trackerListenAddressEnv, defaultTrackerListenAddress),
		RabbitMQURL:   getenv(trackerRabbitMQURLEnv),
		RabbitMQQueue: textSetting(getenv, trackerRabbitMQQueueEnv, defaultTrackerRabbitMQQueue),
	}

	var err error

	if config.RabbitMQURL != "" {
		err = checkBrokerURL(trackerRabbitMQURLEnv, config.RabbitMQURL)
		if err != nil {
			return TrackerConfig{}, err
		}
	}

	config.BufferSize, err = positiveIntSetting(getenv, trackerBufferSizeEnv, defaultTrackerBufferSize)
	if err != nil {
		return TrackerConfig{}, err
	}

	config.DrainDelay, err = durationSetting(getenv, trackerDrainDelayEnv, defaultTrackerDrainDelay)
	if err != nil {
		return TrackerConfig{}, err
	}

	config.ShutdownTimeout, err = durationSetting(getenv, trackerShutdownTimeoutEnv, defaultTrackerShutdownTimeout)
	if err != nil {
		return TrackerConfig{}, err
	}

	return config, nil
}
