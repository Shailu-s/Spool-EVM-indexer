package processor

import (
	"context"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"log/slog"
	"strings"

	"github.com/shailendrasingh/projects/internal/chain"
	"github.com/shailendrasingh/projects/internal/config"
)

// Fetcher runs RPC fetch for BlockRange tasks and sends FetchedBatch to results.
type Fetcher struct {
	chainID      string
	client       *chain.Client
	contracts    []config.ContractFilter
	resultsCh   chan<- FetchedBatch
	tasksCh     <-chan BlockRange
	retryAttempts int
	retryDelay   time.Duration
	logger       *slog.Logger
}

// NewFetcher creates a Fetcher worker.
func NewFetcher(
	chainID string,
	client *chain.Client,
	contracts []config.ContractFilter,
	tasksCh <-chan BlockRange,
	resultsCh chan<- FetchedBatch,
	indexerConfig config.IndexerConfig,
	logger *slog.Logger,
) *Fetcher {
	delay := time.Duration(indexerConfig.RetryBaseDelayMs) * time.Millisecond
	if indexerConfig.RetryMaxAttempts <= 0 {
		indexerConfig.RetryMaxAttempts = 5
	}
	return &Fetcher{
		chainID:        chainID,
		client:         client,
		contracts:      contracts,
		tasksCh:        tasksCh,
		resultsCh:      resultsCh,
		retryAttempts:  indexerConfig.RetryMaxAttempts,
		retryDelay:     delay,
		logger:         logger,
	}
}

// Run consumes tasks and pushes fetched batches (with retry and shrink on -32008).
func (f *Fetcher) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case r, ok := <-f.tasksCh:
			if !ok {
				return nil
			}
			batch, err := f.fetchRangeWithRetry(ctx, r)
			if err != nil {
				f.logger.Error("fetcher failed after retries", slog.Any("error", err), slog.Uint64("from", r.From), slog.Uint64("to", r.To))
				// TODO: could re-queue smaller range
				continue
			}
			select {
			case f.resultsCh <- *batch:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}

func (f *Fetcher) fetchRangeWithRetry(ctx context.Context, r BlockRange) (*FetchedBatch, error) {
	var lastErr error
	from, to := r.From, r.To
	for attempt := 0; attempt < f.retryAttempts; attempt++ {
		batch, err := f.fetchRange(ctx, from, to)
		if err == nil {
			return batch, nil
		}
		lastErr = err
		if isResponseTooBig(err) {
			// Shrink range and retry
			mid := (from + to) / 2
			if mid <= from {
				return nil, lastErr
			}
			to = mid
			f.logger.Debug("shrunk range due to response too big", slog.Uint64("from", from), slog.Uint64("to", to))
			continue
		}
		// Backoff
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(f.retryDelay * time.Duration(attempt+1)):
		}
	}
	return nil, lastErr
}

func (f *Fetcher) fetchRange(ctx context.Context, from, to uint64) (*FetchedBatch, error) {
	addresses := make([]common.Address, 0, len(f.contracts))
	var topic0List []common.Hash
	for _, c := range f.contracts {
		addresses = append(addresses, common.HexToAddress(c.Address))
		for _, t := range c.Topics {
			topic0List = append(topic0List, common.HexToHash(t))
		}
	}
	// If we have topic0 filters, use them; otherwise fetch all logs from addresses
	var topics [][]common.Hash
	if len(topic0List) > 0 {
		topics = [][]common.Hash{topic0List}
	}
	filter := chain.LogFilter{
		FromBlock: big.NewInt(int64(from)),
		ToBlock:   big.NewInt(int64(to)),
		Addresses: addresses,
		Topics:    topics,
	}
	logs, err := f.client.Logs(ctx, filter)
	if err != nil {
		return nil, err
	}
	// Batch-fetch block hashes for unique blocks (for reorg + metadata); always include from/to for cursor
	blockNums := make(map[uint64]struct{})
	blockNums[from] = struct{}{}
	blockNums[to] = struct{}{}
	for _, l := range logs {
		blockNums[l.BlockNumber] = struct{}{}
	}
	blockHashes := make(map[uint64]string)
	for n := range blockNums {
		h, err := f.client.HeaderByNumber(ctx, big.NewInt(int64(n)))
		if err != nil {
			return nil, err
		}
		blockHashes[n] = h.Hash.Hex()
	}
	firstParent := ""
	if h, err := f.client.HeaderByNumber(ctx, big.NewInt(int64(from))); err == nil {
		firstParent = h.ParentHash.Hex()
	}
	return &FetchedBatch{
		ChainID:             f.chainID,
		FromBlock:           from,
		ToBlock:             to,
		Logs:                logs,
		BlockHashes:         blockHashes,
		FirstBlockParentHash: firstParent,
	}, nil
}

// isResponseTooBig detects RPC -32008 or "response too large" type errors.
func isResponseTooBig(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "32008") || strings.Contains(s, "response too large") || strings.Contains(s, "too large")
}
