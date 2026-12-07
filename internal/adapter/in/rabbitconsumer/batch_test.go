package rabbitconsumer

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAcknowledge_EmptyBatchDoesNothing(t *testing.T) {
	batch := &deliveredBatch{}

	assert.NoError(t, batch.Acknowledge())
}
