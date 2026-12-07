package rabbitconsumer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestDefaultOptions(t *testing.T) {
	assert.Equal(t, Options{
		BatchSize:     250,
		FlushInterval: 3 * time.Second,
		RetryMinDelay: 500 * time.Millisecond,
		RetryMaxDelay: 10 * time.Second,
	}, DefaultOptions(250, 3*time.Second))
}
