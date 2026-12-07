// Package clickhousestore stores clicks in ClickHouse.
package clickhousestore

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"

	"clicktracker/internal/click"
)

const (
	dialTimeout        = 5 * time.Second
	readTimeout        = 30 * time.Second
	maxOpenConnections = 2

	// schemaStatement keeps duplicates removable: ReplacingMergeTree merges rows with the same sorting key.
	schemaStatement = `CREATE TABLE IF NOT EXISTS clicks (
    event_id    UUID,
    occurred_at DateTime64(3, 'UTC'),
    account_id  String,
    contact_id  String,
    channel     LowCardinality(String),
    message_id  String,
    target_url  String,
    target_host LowCardinality(String),
    user_agent  String,
    referer     String,
    inserted_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (account_id, occurred_at, event_id)
TTL toDateTime(occurred_at) + INTERVAL 24 MONTH`

	insertStatement = `INSERT INTO clicks (event_id, occurred_at, account_id, contact_id, channel, message_id,
    target_url, target_host, user_agent, referer)`
)

// Options identifies the ClickHouse server; the password is a secret and must not be logged.
type Options struct {
	Address  string
	Database string
	Username string
	Password string
}

// Store implements click.Store on top of ClickHouse.
type Store struct {
	connection driver.Conn
}

var _ click.Store = (*Store)(nil)

// Open connects to ClickHouse and checks the connection.
func Open(ctx context.Context, options Options) (*Store, error) {
	connection, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{options.Address},
		Auth: clickhouse.Auth{
			Database: options.Database,
			Username: options.Username,
			Password: options.Password,
		},
		DialTimeout:  dialTimeout,
		ReadTimeout:  readTimeout,
		MaxOpenConns: maxOpenConnections,
		Compression:  &clickhouse.Compression{Method: clickhouse.CompressionLZ4},
	})
	if err != nil {
		return nil, fmt.Errorf("open clickhouse %s: %w", options.Address, err)
	}

	err = connection.Ping(ctx)
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("ping clickhouse %s: %w", options.Address, err)
	}

	return &Store{connection: connection}, nil
}

// EnsureSchema creates the clicks table when it does not exist yet.
func (store *Store) EnsureSchema(ctx context.Context) error {
	err := store.connection.Exec(ctx, schemaStatement)
	if err != nil {
		return fmt.Errorf("create clicks table: %w", err)
	}

	return nil
}

// Save inserts all clicks with one INSERT; it either stores the whole batch or returns an error.
func (store *Store) Save(ctx context.Context, events []click.Click) error {
	batch, err := store.connection.PrepareBatch(ctx, insertStatement)
	if err != nil {
		return fmt.Errorf("prepare insert: %w", err)
	}

	for _, event := range events {
		err = appendClick(batch, event)
		if err != nil {
			_ = batch.Abort()
			return err
		}
	}

	err = batch.Send()
	if err != nil {
		return fmt.Errorf("send insert of %d clicks: %w", len(events), err)
	}

	return nil
}

// Close releases the connection pool.
func (store *Store) Close() error {
	err := store.connection.Close()
	if err != nil {
		return fmt.Errorf("close clickhouse: %w", err)
	}

	return nil
}

func appendClick(batch driver.Batch, event click.Click) error {
	id, err := uuid.Parse(event.ID)
	if err != nil {
		return fmt.Errorf("parse event id %q: %w", event.ID, err)
	}

	err = batch.Append(
		id, event.OccurredAt, event.AccountID, event.ContactID, event.Channel, event.MessageID,
		event.TargetURL, event.TargetHost, event.UserAgent, event.Referer,
	)
	if err != nil {
		return fmt.Errorf("append click %s: %w", event.ID, err)
	}

	return nil
}
