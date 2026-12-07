package rabbitrecorder

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAwaitConfirmations(t *testing.T) {
	testCases := []struct {
		name          string
		confirmations []confirmation
		wantError     error
	}{
		{"none", nil, nil},
		{"all acknowledged", []confirmation{fakeConfirmation{isAcknowledged: true}, fakeConfirmation{isAcknowledged: true}}, nil},
		{"one rejected", []confirmation{fakeConfirmation{isAcknowledged: true}, fakeConfirmation{}}, errNotConfirmed},
		{"wait fails", []confirmation{fakeConfirmation{err: errBroker}}, errBroker},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := awaitConfirmations(t.Context(), testCase.confirmations)

			if testCase.wantError == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, testCase.wantError)
		})
	}
}

func TestOpen_FailsFastWhenContextIsCancelled(t *testing.T) {
	broker := NewAMQPBroker("amqp://guest:guest@127.0.0.1:1/", "clicks")

	session, err := broker.Open(cancelledContext(t))

	require.Error(t, err)
	assert.Nil(t, session)
}

type fakeConfirmation struct {
	isAcknowledged bool
	err            error
}

func (confirmation fakeConfirmation) WaitContext(context.Context) (bool, error) {
	return confirmation.isAcknowledged, confirmation.err
}
