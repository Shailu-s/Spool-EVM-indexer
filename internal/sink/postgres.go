package sink

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/ethereum/go-ethereum/common"
	_ "github.com/lib/pq"
)

// PostgresSink implements Sink with PostgreSQL.
type PostgresSink struct {
	db *sql.DB
}

// NewPostgresSink creates a sink and ensures schema.
func NewPostgresSink(ctx context.Context, dsn string) (*PostgresSink, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open db: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping db: %w", err)
	}
	s := &PostgresSink{db: db}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *PostgresSink) migrate(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS indexer_events (
			id BIGSERIAL PRIMARY KEY,
			chain_id TEXT NOT NULL,
			block_number BIGINT NOT NULL,
			block_hash TEXT NOT NULL,
			tx_hash TEXT NOT NULL,
			log_index INT NOT NULL,
			address TEXT NOT NULL,
			event_name TEXT NOT NULL,
			decoded JSONB NOT NULL,
			raw_data BYTEA,
			UNIQUE(chain_id, block_number, tx_hash, log_index)
		);
		CREATE INDEX IF NOT EXISTS idx_indexer_events_chain_block ON indexer_events(chain_id, block_number);
		CREATE INDEX IF NOT EXISTS idx_indexer_events_chain_address ON indexer_events(chain_id, address);
		CREATE INDEX IF NOT EXISTS idx_indexer_events_chain_event ON indexer_events(chain_id, event_name);
	`)
	return err
}

// Write implements Sink.
func (s *PostgresSink) Write(ctx context.Context, chainID string, blockNumber uint64, blockHash common.Hash, events []IndexedEvent) error {
	if len(events) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO indexer_events (chain_id, block_number, block_hash, tx_hash, log_index, address, event_name, decoded, raw_data)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (chain_id, block_number, tx_hash, log_index) DO UPDATE SET
			block_hash = EXCLUDED.block_hash,
			decoded = EXCLUDED.decoded,
			raw_data = EXCLUDED.raw_data
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, e := range events {
		decodedJSON, _ := json.Marshal(e.Decoded)
		_, err = stmt.ExecContext(ctx,
			chainID, blockNumber, blockHash.Hex(),
			e.TxHash.Hex(), e.LogIndex, e.Address.Hex(), e.EventName,
			decodedJSON, e.RawData,
		)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Rollback implements Sink.
func (s *PostgresSink) Rollback(ctx context.Context, chainID string, blockFrom uint64) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM indexer_events WHERE chain_id = $1 AND block_number >= $2`,
		chainID, blockFrom,
	)
	return err
}

// Close closes the database connection.
func (s *PostgresSink) Close() error {
	return s.db.Close()
}
