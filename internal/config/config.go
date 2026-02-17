package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// Config is the root indexer configuration.
type Config struct {
	Chains  []ChainConfig  `yaml:"chains"`
	Indexer IndexerConfig  `yaml:"indexer"`
}

// ChainConfig defines one EVM chain to index.
type ChainConfig struct {
	ID                 string   `yaml:"id"`                   // unique key, e.g. "ethereum", "arbitrum"
	ChainID            uint64   `yaml:"chain_id"`              // EVM chain ID
	RPCURL             string   `yaml:"rpc_url"`               // HTTP/WS RPC endpoint
	ConfirmationDepth  uint64   `yaml:"confirmation_depth"`    // blocks behind tip before indexing (reorg safety)
	StartBlock         *uint64  `yaml:"start_block,omitempty"` // optional first block; else from checkpoint or tip
	Contracts          []ContractFilter `yaml:"contracts"`     // address + topics to filter
}

// ContractFilter defines which contract and events to index.
type ContractFilter struct {
	Address string   `yaml:"address"` // contract address (0x...)
	Topics  []string `yaml:"topics"`  // topic0 hashes (event signatures); empty = all events from this address
}

// IndexerConfig holds processor and sink tuning.
type IndexerConfig struct {
	BackfillChunkSize   uint64 `yaml:"backfill_chunk_size"`   // max blocks per eth_getLogs call (e.g. 2000)
	FetcherConcurrency  int    `yaml:"fetcher_concurrency"`   // parallel fetcher workers
	UseBlockReceiptsAPI bool   `yaml:"use_block_receipts_api"` // use eth_getBlockReceipts when available (Geth 1.13+)
	RetryMaxAttempts    int    `yaml:"retry_max_attempts"`
	RetryBaseDelayMs    int    `yaml:"retry_base_delay_ms"`
	ReorgBlockWindow    int    `yaml:"reorg_block_window"`   // number of recent block hashes to keep for reorg detection
}

// DefaultIndexerConfig returns sensible defaults.
func DefaultIndexerConfig() IndexerConfig {
	return IndexerConfig{
		BackfillChunkSize:   2000,
		FetcherConcurrency:  3,
		UseBlockReceiptsAPI: true,
		RetryMaxAttempts:    5,
		RetryBaseDelayMs:    1000,
		ReorgBlockWindow:    200,
	}
}

// Load reads config from a YAML file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var c Config
	if err := yaml.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	// Apply defaults
	for i := range c.Chains {
		if c.Chains[i].ConfirmationDepth == 0 {
			c.Chains[i].ConfirmationDepth = 12
		}
	}
	if c.Indexer.BackfillChunkSize == 0 {
		c.Indexer = DefaultIndexerConfig()
	}
	if c.Indexer.FetcherConcurrency <= 0 {
		c.Indexer.FetcherConcurrency = 3
	}
	if c.Indexer.ReorgBlockWindow <= 0 {
		c.Indexer.ReorgBlockWindow = 200
	}
	return &c, nil
}
