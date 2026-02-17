package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/shailendrasingh/projects/internal/chain"
	"github.com/shailendrasingh/projects/internal/checkpoint"
	"github.com/shailendrasingh/projects/internal/config"
	"github.com/shailendrasingh/projects/internal/decoder"
	"github.com/shailendrasingh/projects/internal/processor"
	"github.com/shailendrasingh/projects/internal/sink"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfgPath := os.Getenv("CONFIG_PATH")
	if cfgPath == "" {
		cfgPath = "configs/indexer.yaml"
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		logger.Error("load config", slog.Any("error", err))
		os.Exit(1)
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://localhost:5432/spool?sslmode=disable"
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	checkpointStore, err := checkpoint.NewPostgresStore(ctx, dsn)
	if err != nil {
		logger.Error("checkpoint store", slog.Any("error", err))
		os.Exit(1)
	}
	defer checkpointStore.Close()
	sinkStore, err := sink.NewPostgresSink(ctx, dsn)
	if err != nil {
		logger.Error("sink", slog.Any("error", err))
		os.Exit(1)
	}
	defer sinkStore.Close()
	// Decoder router: ERC20 Transfer (3 topics)
	erc20Dec, err := decoder.NewABIDecoder(decoder.ERC20TransferABI)
	if err != nil {
		logger.Error("erc20 decoder", slog.Any("error", err))
		os.Exit(1)
	}
	router := decoder.NewRouter()
	router.Register(decoder.ByTopicCount(3), erc20Dec) // ERC20 Transfer has topic0 + from + to
	// Optional: ByAddress for specific contracts from config could be added per chain
	idxCfg := cfg.Indexer
	if idxCfg.BackfillChunkSize == 0 {
		idxCfg = config.DefaultIndexerConfig()
	}
	// HTTP health
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK); w.Write([]byte("ok")) })
	mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK); w.Write([]byte("ready")) })
	srv := &http.Server{Addr: ":8080", Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Warn("http server", slog.Any("error", err))
		}
	}()
	defer srv.Shutdown(context.Background())
	// Run one chain for now
	for _, chainCfg := range cfg.Chains {
		client, err := chain.NewClient(chainCfg.RPCURL)
		if err != nil {
			logger.Error("chain client", slog.String("chain", chainCfg.ID), slog.Any("error", err))
			continue
		}
		taskCap := idxCfg.FetcherConcurrency * 2
		if taskCap < 4 {
			taskCap = 4
		}
		tasksCh := make(chan processor.BlockRange, taskCap)
		resultsCh := make(chan processor.FetchedBatch, taskCap)
		planner := processor.NewPlanner(chainCfg, idxCfg, checkpointStore, client, tasksCh, logger)
		fetcher := processor.NewFetcher(chainCfg.ID, client, chainCfg.Contracts, tasksCh, resultsCh, idxCfg, logger)
		arbiter := processor.NewArbiter(chainCfg.ID, checkpointStore, sinkStore, router, idxCfg.ReorgBlockWindow, resultsCh, nil, logger)
		go func() {
			if err := planner.Run(ctx); err != nil && ctx.Err() == nil {
				logger.Error("planner", slog.String("chain", chainCfg.ID), slog.Any("error", err))
			}
		}()
		for i := 0; i < idxCfg.FetcherConcurrency; i++ {
			go func() {
				_ = fetcher.Run(ctx)
			}()
		}
		go func() {
			if err := arbiter.Run(ctx); err != nil && ctx.Err() == nil {
				logger.Error("arbiter", slog.String("chain", chainCfg.ID), slog.Any("error", err))
			}
		}()
		logger.Info("started chain", slog.String("chain", chainCfg.ID), slog.String("rpc", chainCfg.RPCURL))
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	logger.Info("shutting down")
	cancel()
	time.Sleep(2 * time.Second)
}
