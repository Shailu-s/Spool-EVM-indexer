package sink

import (
	"context"

	"github.com/ethereum/go-ethereum/common"

	"github.com/shailendrasingh/projects/internal/decoder"
)

// IndexedEvent pairs a decoded event with chain and block metadata for storage.
type IndexedEvent struct {
	ChainID     string
	BlockNumber uint64
	BlockHash   common.Hash
	TxHash      common.Hash
	LogIndex    uint
	Address     common.Address
	EventName   string
	Decoded     map[string]interface{}
	RawData     []byte
}

// FromDecoded builds an IndexedEvent from a DecodedEvent and block info.
func FromDecoded(chainID string, blockNum uint64, blockHash common.Hash, e *decoder.DecodedEvent) IndexedEvent {
	return IndexedEvent{
		ChainID:     chainID,
		BlockNumber: blockNum,
		BlockHash:   blockHash,
		TxHash:      e.Log.TxHash,
		LogIndex:    e.Log.Index,
		Address:     e.Log.Address,
		EventName:   e.EventName,
		Decoded:     e.Args,
		RawData:     e.RawData,
	}
}

// Sink is the commit and rollback layer for indexed events.
type Sink interface {
	// Write persists events and advances cursor; must be idempotent/atomic where possible.
	Write(ctx context.Context, chainID string, blockNumber uint64, blockHash common.Hash, events []IndexedEvent) error
	// Rollback removes all data for the chain from blockFrom (inclusive) onward and resets cursor.
	Rollback(ctx context.Context, chainID string, blockFrom uint64) error
}
