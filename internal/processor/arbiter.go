package processor

import (
	"context"
	"log/slog"
	"sort"

	"github.com/ethereum/go-ethereum/common"

	"github.com/shailendrasingh/projects/internal/checkpoint"
	"github.com/shailendrasingh/projects/internal/decoder"
	"github.com/shailendrasingh/projects/internal/sink"
)

// Arbiter receives FetchedBatch, validates reorg, orders by block, decodes, writes to Sink, updates Checkpoint.
type Arbiter struct {
	chainID        string
	checkpoint     checkpoint.Store
	sink           sink.Sink
	decoder        *decoder.Router
	reorgWindow    int
	resultsCh      <-chan FetchedBatch
	blockHashesCh  chan<- blockHashUpdate
	logger         *slog.Logger
}

type blockHashUpdate struct {
	chainID string
	hashes  []checkpoint.BlockHashRecord
}

// NewArbiter creates an Arbiter.
func NewArbiter(
	chainID string,
	checkpoint checkpoint.Store,
	sink sink.Sink,
	decoder *decoder.Router,
	reorgWindow int,
	resultsCh <-chan FetchedBatch,
	blockHashesCh chan<- blockHashUpdate,
	logger *slog.Logger,
) *Arbiter {
	return &Arbiter{
		chainID:       chainID,
		checkpoint:     checkpoint,
		sink:          sink,
		decoder:       decoder,
		reorgWindow:   reorgWindow,
		resultsCh:     resultsCh,
		blockHashesCh: blockHashesCh,
		logger:        logger,
	}
}

// Run processes batches: reorg check, sort by block, decode, write, update cursor and block hashes.
func (a *Arbiter) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case batch, ok := <-a.resultsCh:
			if !ok {
				return nil
			}
			if err := a.processBatch(ctx, &batch); err != nil {
				a.logger.Error("arbiter process batch failed", slog.Any("error", err), slog.String("chain", batch.ChainID))
				// Continue to next batch
			}
		}
	}
}

func (a *Arbiter) processBatch(ctx context.Context, batch *FetchedBatch) error {
	cur, err := a.checkpoint.GetCursor(ctx, batch.ChainID)
	if err != nil {
		return err
	}
	// Reorg check: if we have a cursor, the first block in this range must extend the canonical chain.
	if cur != nil && cur.BlockNumber >= batch.FromBlock {
		// Overlap or already past; skip or trim
		if batch.ToBlock <= cur.BlockNumber {
			return nil
		}
		batch.FromBlock = cur.BlockNumber + 1
		// Trim logs and block hashes to match
		logs := batch.Logs[:0]
		for _, l := range batch.Logs {
			if l.BlockNumber >= batch.FromBlock {
				logs = append(logs, l)
			}
		}
		batch.Logs = logs
		for n := range batch.BlockHashes {
			if n < batch.FromBlock {
				delete(batch.BlockHashes, n)
			}
		}
	}
	if cur != nil && batch.FromBlock == cur.BlockNumber+1 && batch.FromBlock > 0 {
		// Reorg check: first block in batch must have parent == current cursor block hash
		if batch.FirstBlockParentHash != "" && common.HexToHash(batch.FirstBlockParentHash) != cur.BlockHash {
			hashes, _ := a.checkpoint.GetBlockHashes(ctx, batch.ChainID, a.reorgWindow)
			return a.handleReorg(ctx, batch.ChainID, cur.BlockNumber, hashes)
		}
	}
	// Sort logs by block then log index
	sort.Slice(batch.Logs, func(i, j int) bool {
		if batch.Logs[i].BlockNumber != batch.Logs[j].BlockNumber {
			return batch.Logs[i].BlockNumber < batch.Logs[j].BlockNumber
		}
		return batch.Logs[i].Index < batch.Logs[j].Index
	})
	// Group by block and decode + write
	eventsByBlock := make(map[uint64][]sink.IndexedEvent)
	for _, l := range batch.Logs {
		decoded, err := a.decoder.Decode(l)
		if err != nil {
			a.logger.Debug("decode failed, skipping log", slog.Any("error", err), slog.Uint64("block", l.BlockNumber))
			continue
		}
		if decoded == nil {
			continue
		}
		blockHash := common.Hash{}
		if h, ok := batch.BlockHashes[l.BlockNumber]; ok {
			blockHash = common.HexToHash(h)
		}
		eventsByBlock[l.BlockNumber] = append(eventsByBlock[l.BlockNumber], sink.FromDecoded(batch.ChainID, l.BlockNumber, blockHash, decoded))
	}
	// Write events per block (each block once)
	written := make(map[uint64]bool)
	for _, l := range batch.Logs {
		if written[l.BlockNumber] {
			continue
		}
		evs := eventsByBlock[l.BlockNumber]
		if len(evs) == 0 {
			continue
		}
		written[l.BlockNumber] = true
		blockHash := common.HexToHash(batch.BlockHashes[l.BlockNumber])
		if err := a.sink.Write(ctx, batch.ChainID, l.BlockNumber, blockHash, evs); err != nil {
			return err
		}
	}
	// Advance cursor to end of range (batch.ToBlock) so we don't re-fetch empty blocks
	lastBlock := batch.ToBlock
	lastHash := common.Hash{}
	if h, ok := batch.BlockHashes[lastBlock]; ok {
		lastHash = common.HexToHash(h)
	} else if len(batch.BlockHashes) > 0 {
		// ToBlock might be beyond last block with logs; use highest we have
		for n, h := range batch.BlockHashes {
			if n <= batch.ToBlock && n > lastBlock {
				lastBlock = n
				lastHash = common.HexToHash(h)
			}
		}
		if lastHash == (common.Hash{}) {
			for n, h := range batch.BlockHashes {
				if n > lastBlock {
					lastBlock = n
					lastHash = common.HexToHash(h)
				}
			}
		}
	}
	if lastHash == (common.Hash{}) && len(batch.BlockHashes) > 0 {
		blocks := make([]uint64, 0, len(batch.BlockHashes))
		for n := range batch.BlockHashes {
			blocks = append(blocks, n)
		}
		sort.Slice(blocks, func(i, j int) bool { return blocks[i] < blocks[j] })
		lastBlock = blocks[len(blocks)-1]
		lastHash = common.HexToHash(batch.BlockHashes[lastBlock])
	}
	if lastBlock > 0 {
		cursor := &checkpoint.Cursor{
			ChainID:     batch.ChainID,
			BlockNumber: lastBlock,
			BlockHash:   lastHash,
		}
		if err := a.checkpoint.SetCursor(ctx, batch.ChainID, cursor); err != nil {
			return err
		}
		hashRecords := make([]checkpoint.BlockHashRecord, 0, len(batch.BlockHashes))
		for n, h := range batch.BlockHashes {
			hashRecords = append(hashRecords, checkpoint.BlockHashRecord{BlockNumber: n, BlockHash: common.HexToHash(h)})
		}
		sort.Slice(hashRecords, func(i, j int) bool { return hashRecords[i].BlockNumber < hashRecords[j].BlockNumber })
		if err := a.checkpoint.AppendBlockHashes(ctx, batch.ChainID, hashRecords); err != nil {
			return err
		}
		if a.blockHashesCh != nil {
			select {
			case a.blockHashesCh <- blockHashUpdate{chainID: batch.ChainID, hashes: hashRecords}:
			default:
			}
		}
		// Trim old block hashes to keep window
		_ = a.checkpoint.TrimBlockHashes(ctx, batch.ChainID, lastBlock-uint64(a.reorgWindow))
	}
	return nil
}

func (a *Arbiter) handleReorg(ctx context.Context, chainID string, rollbackTo uint64, hashes []checkpoint.BlockHashRecord) error {
	// Find common ancestor: rollback Sink and Checkpoint to rollbackTo
	if err := a.sink.Rollback(ctx, chainID, rollbackTo+1); err != nil {
		return err
	}
	cursor := &checkpoint.Cursor{ChainID: chainID, BlockNumber: rollbackTo, BlockHash: common.Hash{}}
	for _, h := range hashes {
		if h.BlockNumber == rollbackTo {
			cursor.BlockHash = h.BlockHash
			break
		}
	}
	if err := a.checkpoint.SetCursor(ctx, chainID, cursor); err != nil {
		return err
	}
	if err := a.checkpoint.DeleteBlockHashesAbove(ctx, chainID, rollbackTo); err != nil {
		return err
	}
	a.logger.Info("reorg handled", slog.String("chain", chainID), slog.Uint64("rollback_to", rollbackTo))
	return nil
}
