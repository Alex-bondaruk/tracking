package rabbitconsumer

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"clicktracker/internal/click"
)

const validID = "0194f3a2-7c1e-7d3b-9a4e-5b6c7d8e9f01"

func TestDecode_AcceptsValidClick(t *testing.T) {
	want := validClick()

	got, err := decode("click.v1", encode(t, want))

	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestDecode_RejectsUnusableMessages(t *testing.T) {
	withoutTime := validClick()
	withoutTime.OccurredAt = time.Time{}
	withoutAccount := validClick()
	withoutAccount.AccountID = ""
	withoutContact := validClick()
	withoutContact.ContactID = ""
	badID := validClick()
	badID.ID = "not-a-uuid"
	emptyID := validClick()
	emptyID.ID = ""

	testCases := []struct {
		name        string
		messageType string
		body        []byte
		wantError   error
	}{
		{"future format version", "click.v2", encode(t, validClick()), errUnsupportedType},
		{"no type", "", encode(t, validClick()), errUnsupportedType},
		{"broken json", "click.v1", []byte("{not json"), errInvalidBody},
		{"empty body", "click.v1", nil, errInvalidBody},
		{"json of wrong shape", "click.v1", []byte(`["a"]`), errInvalidBody},
		{"event id not a uuid", "click.v1", encode(t, badID), errInvalidClick},
		{"event id missing", "click.v1", encode(t, emptyID), errInvalidClick},
		{"time missing", "click.v1", encode(t, withoutTime), errInvalidClick},
		{"account missing", "click.v1", encode(t, withoutAccount), errInvalidClick},
		{"contact missing", "click.v1", encode(t, withoutContact), errInvalidClick},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := decode(testCase.messageType, testCase.body)

			require.ErrorIs(t, err, testCase.wantError)
		})
	}
}

func TestPreview_CutsLongBodies(t *testing.T) {
	assert.Equal(t, "short", preview([]byte("short")))
	assert.Len(t, preview(make([]byte, 1000)), maxLoggedBody)
}

func validClick() click.Click {
	return click.Click{
		ID:         validID,
		OccurredAt: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC),
		AccountID:  "a1",
		ContactID:  "c2",
		Channel:    "email",
		MessageID:  "m-1",
		TargetURL:  "https://some-business.com/p",
		TargetHost: "some-business.com",
		UserAgent:  "Mozilla/5.0",
		Referer:    "https://mail.example.com/",
	}
}

func encode(t *testing.T, event click.Click) []byte {
	t.Helper()

	body, err := json.Marshal(event)
	require.NoError(t, err)

	return body
}
