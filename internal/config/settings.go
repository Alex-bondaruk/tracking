// Package config reads the tracker and worker settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

var (
	errNotPositive      = errors.New("value must be positive")
	errInvalidBrokerURL = errors.New("value is not a valid amqp or amqps url")
)

func textSetting(getenv func(string) string, name string, fallback string) string {
	value := getenv(name)
	if value == "" {
		return fallback
	}

	return value
}

func positiveIntSetting(getenv func(string) string, name string, fallback int) (int, error) {
	text := getenv(name)
	if text == "" {
		return fallback, nil
	}

	number, err := strconv.Atoi(text)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	if number <= 0 {
		return 0, fmt.Errorf("%s: %w", name, errNotPositive)
	}

	return number, nil
}

func durationSetting(getenv func(string) string, name string, fallback time.Duration) (time.Duration, error) {
	text := getenv(name)
	if text == "" {
		return fallback, nil
	}

	duration, err := time.ParseDuration(text)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	if duration <= 0 {
		return 0, fmt.Errorf("%s: %w", name, errNotPositive)
	}

	return duration, nil
}

// checkBrokerURL rejects a malformed RabbitMQ url; its error never contains the value, which may hold a password.
func checkBrokerURL(name string, rawURL string) error {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "amqp" && parsed.Scheme != "amqps") {
		return fmt.Errorf("%s: %w", name, errInvalidBrokerURL)
	}

	return nil
}
