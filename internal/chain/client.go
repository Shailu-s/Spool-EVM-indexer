package chain

import (
	"context"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
)

// Client wraps ethclient for indexing: blocks, logs, and block receipts.
type Client struct {
	*ethclient.Client
	rpcURL string
}

// NewClient creates an RPC client for the given URL.
func NewClient(rpcURL string) (*Client, error) {
	client, err := ethclient.Dial(rpcURL)
	if err != nil {
		return nil, fmt.Errorf("dial rpc: %w", err)
	}
	return &Client{Client: client, rpcURL: rpcURL}, nil
}

// BlockHeader holds minimal block info for reorg and timestamp.
type BlockHeader struct {
	Number     uint64
	Hash       common.Hash
	ParentHash common.Hash
	Timestamp  uint64
}

// BlockReceipts holds receipts for one block (for eth_getBlockReceipts style).
type BlockReceipts struct {
	BlockNumber uint64
	BlockHash   common.Hash
	Receipts    []*types.Receipt
}

// LogFilter is the eth_getLogs filter.
type LogFilter struct {
	FromBlock *big.Int
	ToBlock   *big.Int
	Addresses []common.Address
	Topics    [][]common.Hash // topics[0] = topic0 list, etc.
}

// HeaderByNumber returns block header info.
func (c *Client) HeaderByNumber(ctx context.Context, n *big.Int) (*BlockHeader, error) {
	h, err := c.Client.HeaderByNumber(ctx, n)
	if err != nil {
		return nil, err
	}
	return &BlockHeader{
		Number:     h.Number.Uint64(),
		Hash:       h.Hash(),
		ParentHash: h.ParentHash,
		Timestamp:  h.Time,
	}, nil
}

// BlockNumber returns latest block number.
func (c *Client) BlockNumber(ctx context.Context) (uint64, error) {
	n, err := c.Client.BlockNumber(ctx)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// Logs fetches logs for the given filter (eth_getLogs).
func (c *Client) Logs(ctx context.Context, f LogFilter) ([]types.Log, error) {
	q := ethereum.FilterQuery{
		FromBlock: f.FromBlock,
		ToBlock:   f.ToBlock,
		Addresses: f.Addresses,
	}
	if len(f.Topics) > 0 {
		q.Topics = f.Topics
	}
	logs, err := c.Client.FilterLogs(ctx, q)
	if err != nil {
		return nil, err
	}
	return logs, nil
}

// ReceiptsForBlock fetches all receipts for one block.
// Prefer this when RPC supports it (Geth 1.13+, Erigon) for follow mode.
func (c *Client) ReceiptsForBlock(ctx context.Context, blockNum uint64) (*BlockReceipts, error) {
	header, err := c.HeaderByNumber(ctx, big.NewInt(int64(blockNum)))
	if err != nil {
		return nil, err
	}
	block, err := c.Client.BlockByNumber(ctx, big.NewInt(int64(blockNum)))
	if err != nil {
		return nil, err
	}
	receipts := make([]*types.Receipt, 0, len(block.Transactions()))
	for i := range block.Transactions() {
		r, err := c.Client.TransactionReceipt(ctx, block.Transactions()[i].Hash())
		if err != nil {
			return nil, err
		}
		receipts = append(receipts, r)
	}
	return &BlockReceipts{
		BlockNumber: blockNum,
		BlockHash:   header.Hash,
		Receipts:    receipts,
	}, nil
}

// LogsFromReceipts flattens logs from receipts with block metadata.
func LogsFromReceipts(br *BlockReceipts) []types.Log {
	var out []types.Log
	for _, r := range br.Receipts {
		for i := range r.Logs {
			l := *r.Logs[i]
			l.BlockNumber = br.BlockNumber
			l.BlockHash = br.BlockHash
			out = append(out, l)
		}
	}
	return out
}
