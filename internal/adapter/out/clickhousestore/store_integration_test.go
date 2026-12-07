//go:build integration

package clickhousestore

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"clicktracker/internal/click"
)

const addressEnv = "TRACKER_TEST_CLICKHOUSE_ADDR"

func TestIntegration_EnsureSchemaIsRepeatable(t *testing.T) {
	store, _ := openTestStore(t)

	require.NoError(t, store.EnsureSchema(t.Context()))
	require.NoError(t, store.EnsureSchema(t.Context()))
}

func TestIntegration_SaveStoresEveryField(t *testing.T) {
	store, admin := openTestStore(t)
	occurredAt := time.Date(2026, 12, 4, 10, 30, 15, 123_000_000, time.UTC)
	event := testClick(occurredAt)

	require.NoError(t, store.Save(t.Context(), []click.Click{event}))

	var (
		id          uuid.UUID
		storedAt    time.Time
		account     string
		contact     string
		channel     string
		message     string
		targetURL   string
		targetHost  string
		userAgent   string
		referer     string
		insertCount uint64
	)
	row := admin.QueryRow(t.Context(), `SELECT event_id, occurred_at, account_id, contact_id, channel, message_id,
		target_url, target_host, user_agent, referer, count() OVER () FROM clicks`)
	require.NoError(t, row.Scan(&id, &storedAt, &account, &contact, &channel, &message, &targetURL, &targetHost, &userAgent, &referer, &insertCount))
	assert.Equal(t, event.ID, id.String())
	assert.True(t, occurredAt.Equal(storedAt), "stored %v, want %v", storedAt, occurredAt)
	assert.Equal(t, "a1", account)
	assert.Equal(t, "c2", contact)
	assert.Equal(t, "email", channel)
	assert.Equal(t, "m-17", message)
	assert.Equal(t, "https://some-business.com/p?x=1", targetURL)
	assert.Equal(t, "some-business.com", targetHost)
	assert.Equal(t, "Mozilla/5.0 (Привіт)", userAgent)
	assert.Equal(t, "https://mail.example.com/", referer)
	assert.Equal(t, uint64(1), insertCount)
}

func TestIntegration_SaveLargeBatch(t *testing.T) {
	store, admin := openTestStore(t)
	const total = 5000
	events := make([]click.Click, 0, total)
	for range total {
		events = append(events, testClick(time.Now().UTC()))
	}

	require.NoError(t, store.Save(t.Context(), events))

	assert.Equal(t, uint64(total), countRows(t, admin, "SELECT count() FROM clicks"))
}

func TestIntegration_DuplicateClickBecomesOneRowAfterMerge(t *testing.T) {
	store, admin := openTestStore(t)
	event := testClick(time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC))

	require.NoError(t, store.Save(t.Context(), []click.Click{event}))
	require.NoError(t, store.Save(t.Context(), []click.Click{event}))

	assert.Equal(t, uint64(1), countRows(t, admin, "SELECT count() FROM clicks FINAL"))
	require.NoError(t, admin.Exec(t.Context(), "OPTIMIZE TABLE clicks FINAL"))
	assert.Equal(t, uint64(1), countRows(t, admin, "SELECT count() FROM clicks"))
}

func TestIntegration_DistinctClicksWithSameTimestampAreBothKept(t *testing.T) {
	store, admin := openTestStore(t)
	moment := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)

	require.NoError(t, store.Save(t.Context(), []click.Click{testClick(moment), testClick(moment)}))
	require.NoError(t, admin.Exec(t.Context(), "OPTIMIZE TABLE clicks FINAL"))

	assert.Equal(t, uint64(2), countRows(t, admin, "SELECT count() FROM clicks"))
}

func TestIntegration_SaveRejectsInvalidEventID(t *testing.T) {
	store, admin := openTestStore(t)
	event := testClick(time.Now().UTC())
	event.ID = "not-a-uuid"

	err := store.Save(t.Context(), []click.Click{testClick(time.Now().UTC()), event})

	require.ErrorContains(t, err, "parse event id")
	assert.Equal(t, uint64(0), countRows(t, admin, "SELECT count() FROM clicks"), "a failed batch must store nothing")
}

func TestIntegration_FailedSavesDoNotExhaustConnectionPool(t *testing.T) {
	store, admin := openTestStore(t)
	invalid := testClick(time.Now().UTC())
	invalid.ID = "not-a-uuid"

	for range maxOpenConnections * 3 {
		require.Error(t, store.Save(t.Context(), []click.Click{testClick(time.Now().UTC()), invalid}))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	require.NoError(t, store.Save(ctx, []click.Click{testClick(time.Now().UTC())}))
	assert.Equal(t, uint64(1), countRows(t, admin, "SELECT count() FROM clicks"))
}

func TestIntegration_OpenFailsForUnreachableServer(t *testing.T) {
	store, err := Open(t.Context(), Options{Address: "127.0.0.1:1", Database: "default", Username: "default"})

	require.Error(t, err)
	assert.Nil(t, store)
}

func testClick(occurredAt time.Time) click.Click {
	return click.Click{
		ID:         uuid.Must(uuid.NewV7()).String(),
		OccurredAt: occurredAt,
		AccountID:  "a1",
		ContactID:  "c2",
		Channel:    "email",
		MessageID:  "m-17",
		TargetURL:  "https://some-business.com/p?x=1",
		TargetHost: "some-business.com",
		UserAgent:  "Mozilla/5.0 (Привіт)",
		Referer:    "https://mail.example.com/",
	}
}

func countRows(t *testing.T, connection driver.Conn, query string) uint64 {
	t.Helper()

	var count uint64
	require.NoError(t, connection.QueryRow(t.Context(), query).Scan(&count))

	return count
}

// openTestStore returns a store working in a fresh database plus an admin connection to that database.
func openTestStore(t *testing.T) (*Store, driver.Conn) {
	t.Helper()

	address := os.Getenv(addressEnv)
	if address == "" {
		t.Skipf("%s is not set", addressEnv)
	}

	admin, err := clickhouse.Open(&clickhouse.Options{Addr: []string{address}})
	require.NoError(t, err)
	database := fmt.Sprintf("clicks_test_%d", time.Now().UnixNano())
	require.NoError(t, admin.Exec(t.Context(), "CREATE DATABASE "+database))
	t.Cleanup(func() {
		_ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+database)
		_ = admin.Close()
	})

	store, err := Open(t.Context(), Options{Address: address, Database: database, Username: "default"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	require.NoError(t, store.EnsureSchema(t.Context()))

	scoped, err := clickhouse.Open(&clickhouse.Options{Addr: []string{address}, Auth: clickhouse.Auth{Database: database}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = scoped.Close() })

	return store, scoped
}
