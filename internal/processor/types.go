package processor

import (
	"github.com/ethereum/go-ethereum/core/types"
)

// BlockRange is a task for the Fetcher.
type BlockRange struct {
	From uint64
	To   uint64
}

// FetchedBatch is the result of fetching logs for a block range (with block hashes for reorg).
type FetchedBatch struct {
	ChainID             string
	FromBlock           uint64
	ToBlock             uint64
	Logs                []types.Log
	BlockHashes         map[uint64]string // block number -> hex hash
	FirstBlockParentHash string            // parent of FromBlock, for reorg check
}
