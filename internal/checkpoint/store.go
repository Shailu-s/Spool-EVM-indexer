package checkpoint

import (
	"context"

	"github.com/ethereum/go-ethereum/common"
)

// Cursor is the indexed position for one chain.
type Cursor struct {
	ChainID     string
	BlockNumber uint64
	BlockHash   common.Hash
}

// BlockHashRecord is used for reorg detection (rolling window).
type BlockHashRecord struct {
	BlockNumber uint64
	BlockHash   common.Hash
}

// Store persists and retrieves indexer cursor and optional block hash window for reorg detection.
type Store interface {
	// GetCursor returns the current cursor for the chain, or nil if never indexed.
	GetCursor(ctx context.Context, chainID string) (*Cursor, error)
	// SetCursor atomically updates the cursor for the chain.
	SetCursor(ctx context.Context, chainID string, c *Cursor) error
	// AppendBlockHashes appends block hashes for the reorg window (call after indexing a range).
	AppendBlockHashes(ctx context.Context, chainID string, hashes []BlockHashRecord) error
	// GetBlockHashes returns the last N block hashes for the chain (oldest first).
	GetBlockHashes(ctx context.Context, chainID string, n int) ([]BlockHashRecord, error)
	// TrimBlockHashes keeps only the last n records; call after rollback or to cap size.
	TrimBlockHashes(ctx context.Context, chainID string, keepFromBlock uint64) error
	// DeleteBlockHashesAbove removes all block hash records for the chain with block_number > blockNum.
	DeleteBlockHashesAbove(ctx context.Context, chainID string, blockNum uint64) error
}
