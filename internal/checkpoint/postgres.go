package checkpoint

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/ethereum/go-ethereum/common"
	_ "github.com/lib/pq"
)

// PostgresStore implements Store with PostgreSQL.
type PostgresStore struct {
	db *sql.DB
}

// NewPostgresStore creates a checkpoint store and ensures schema.
func NewPostgresStore(ctx context.Context, dsn string) (*PostgresStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open db: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping db: %w", err)
	}
	s := &PostgresStore{db: db}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *PostgresStore) migrate(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS indexer_cursor (
			chain_id TEXT PRIMARY KEY,
			block_number BIGINT NOT NULL,
			block_hash TEXT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS indexer_block_hashes (
			id BIGSERIAL PRIMARY KEY,
			chain_id TEXT NOT NULL,
			block_number BIGINT NOT NULL,
			block_hash TEXT NOT NULL,
			UNIQUE(chain_id, block_number)
		);
		CREATE INDEX IF NOT EXISTS idx_indexer_block_hashes_chain_block ON indexer_block_hashes(chain_id, block_number DESC);
	`)
	return err
}

// GetCursor implements Store.
func (s *PostgresStore) GetCursor(ctx context.Context, chainID string) (*Cursor, error) {
	var blockNumber uint64
	var blockHash string
	err := s.db.QueryRowContext(ctx,
		`SELECT block_number, block_hash FROM indexer_cursor WHERE chain_id = $1`,
		chainID,
	).Scan(&blockNumber, &blockHash)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &Cursor{
		ChainID:     chainID,
		BlockNumber: blockNumber,
		BlockHash:   common.HexToHash(blockHash),
	}, nil
}

// SetCursor implements Store.
func (s *PostgresStore) SetCursor(ctx context.Context, chainID string, c *Cursor) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO indexer_cursor (chain_id, block_number, block_hash) VALUES ($1, $2, $3)
		 ON CONFLICT (chain_id) DO UPDATE SET block_number = $2, block_hash = $3`,
		chainID, c.BlockNumber, c.BlockHash.Hex(),
	)
	return err
}

// AppendBlockHashes implements Store.
func (s *PostgresStore) AppendBlockHashes(ctx context.Context, chainID string, hashes []BlockHashRecord) error {
	if len(hashes) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx,
		`INSERT INTO indexer_block_hashes (chain_id, block_number, block_hash)
		 VALUES ($1, $2, $3) ON CONFLICT (chain_id, block_number) DO UPDATE SET block_hash = $3`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, h := range hashes {
		_, err = stmt.ExecContext(ctx, chainID, h.BlockNumber, h.BlockHash.Hex())
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// GetBlockHashes implements Store.
func (s *PostgresStore) GetBlockHashes(ctx context.Context, chainID string, n int) ([]BlockHashRecord, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT block_number, block_hash FROM indexer_block_hashes
		 WHERE chain_id = $1 ORDER BY block_number DESC LIMIT $2`,
		chainID, n,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BlockHashRecord
	for rows.Next() {
		var num uint64
		var h string
		if err := rows.Scan(&num, &h); err != nil {
			return nil, err
		}
		out = append(out, BlockHashRecord{BlockNumber: num, BlockHash: common.HexToHash(h)})
	}
	// reverse so oldest first
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, rows.Err()
}

// TrimBlockHashes implements Store.
func (s *PostgresStore) TrimBlockHashes(ctx context.Context, chainID string, keepFromBlock uint64) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM indexer_block_hashes WHERE chain_id = $1 AND block_number < $2`,
		chainID, keepFromBlock,
	)
	return err
}

// DeleteBlockHashesAbove implements Store.
func (s *PostgresStore) DeleteBlockHashesAbove(ctx context.Context, chainID string, blockNum uint64) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM indexer_block_hashes WHERE chain_id = $1 AND block_number > $2`,
		chainID, blockNum,
	)
	return err
}

// Close closes the database connection.
func (s *PostgresStore) Close() error {
	return s.db.Close()
}
