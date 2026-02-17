package processor

import (
	"context"
	"log/slog"
	"time"

	"github.com/shailendrasingh/projects/internal/checkpoint"
	"github.com/shailendrasingh/projects/internal/config"
)

// Planner emits BlockRange tasks. It respects confirmation depth and checkpoint.
type Planner struct {
	chainConfig config.ChainConfig
	indexerConfig config.IndexerConfig
	checkpoint   checkpoint.Store
	chainClient  ChainClient
	tasksCh     chan<- BlockRange
	logger      *slog.Logger
}

// ChainClient is the minimal interface the Planner needs (current block, optional start).
type ChainClient interface {
	BlockNumber(ctx context.Context) (uint64, error)
}

// NewPlanner creates a Planner that sends tasks to tasksCh.
func NewPlanner(
	chainConfig config.ChainConfig,
	indexerConfig config.IndexerConfig,
	checkpoint checkpoint.Store,
	chainClient ChainClient,
	tasksCh chan<- BlockRange,
	logger *slog.Logger,
) *Planner {
	return &Planner{
		chainConfig:   chainConfig,
		indexerConfig: indexerConfig,
		checkpoint:    checkpoint,
		chainClient:   chainClient,
		tasksCh:       tasksCh,
		logger:        logger,
	}
}

// Run starts the planner loop: determine next range, push to tasksCh, then follow at tip.
func (p *Planner) Run(ctx context.Context) error {
	cur, err := p.checkpoint.GetCursor(ctx, p.chainConfig.ID)
	if err != nil {
		return err
	}
	var from uint64
	if cur != nil {
		from = cur.BlockNumber + 1
	} else if p.chainConfig.StartBlock != nil {
		from = *p.chainConfig.StartBlock
	}
	if from == 0 {
		// Start from (latest - confirmation_depth) so we don't index unfinalized
		latest, err := p.chainClient.BlockNumber(ctx)
		if err != nil {
			return err
		}
		if latest > p.chainConfig.ConfirmationDepth {
			from = latest - p.chainConfig.ConfirmationDepth
		} else {
			from = 1
		}
		p.logger.Info("no checkpoint, starting from tip minus confirmation",
			slog.String("chain", p.chainConfig.ID),
			slog.Uint64("from", from),
			slog.Uint64("latest", latest))
	}
	chunk := p.indexerConfig.BackfillChunkSize
	if chunk == 0 {
		chunk = 2000
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		latest, err := p.chainClient.BlockNumber(ctx)
		if err != nil {
			p.logger.Warn("failed to get block number", slog.Any("error", err))
			continue
		}
		target := uint64(0)
		if latest > p.chainConfig.ConfirmationDepth {
			target = latest - p.chainConfig.ConfirmationDepth
		} else {
			target = latest
		}
		if from > target {
			// Caught up; wait then re-check
			p.logger.Debug("planner caught up", slog.String("chain", p.chainConfig.ID), slog.Uint64("from", from))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(12 * time.Second):
			}
			continue
		}
		to := from + chunk - 1
		if to > target {
			to = target
		}
		select {
		case p.tasksCh <- BlockRange{From: from, To: to}:
			p.logger.Debug("planner scheduled range", slog.Uint64("from", from), slog.Uint64("to", to))
			from = to + 1
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
