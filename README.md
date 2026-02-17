# Spool — Production-grade Community EVM Indexer

A **fast**, **scalable**, and **efficient** EVM indexer in Go—production-grade and built for the community. Config-driven and multi-chain: add your chain, RPC, and contracts in YAML with no code changes. Get reorg-safe event indexing into PostgreSQL with one command.

**Use it to:** index any EVM chain (Ethereum, L2s, etc.), filter by contract address and event signatures, and query decoded events from Postgres. Ideal for dashboards, analytics, and off-chain services. Designed for speed, tunable concurrency, and industry-standard reorg handling.

---

## How to use

### 1. Add your config

Copy the example config and edit it with **your chain, RPC, and contracts**:

```bash
cp configs/indexer.example.yaml configs/indexer.yaml
```

Edit `configs/indexer.yaml`:

- **Chain**: Set `id`, `chain_id`, and `rpc_url` (your Ethereum or L2 RPC endpoint).
- **Contracts**: For each contract you want to index, add:
  - `address` — contract address (e.g. `0x...`).
  - `topics` — list of event signature hashes (topic0). Use [topic0 for common events](https://emn178.github.io/online-tools/keccak_256.html) (e.g. `Transfer(address,address,uint256)` → `0xddf25...`), or leave empty to index all events from that address.

Example for one chain and one contract:

```yaml
chains:
  - id: ethereum
    chain_id: 1
    rpc_url: "https://your-rpc-endpoint"
    confirmation_depth: 12
    contracts:
      - address: "0xYourContractAddress"
        topics:
          - "0xEventTopic0Hash"
```

You can add multiple chains and multiple contracts per chain. See [configs/indexer.example.yaml](configs/indexer.example.yaml) for the full shape.

### 2. Run the indexer

**With Docker (recommended)** — Postgres and indexer in one command:

```bash
docker compose up --build
```

- Postgres: `localhost:5432` (user `spool`, password `spool`, db `spool`).
- Indexer: `http://localhost:8080/health` and `http://localhost:8080/ready`.

Background: `docker compose up --build -d`.

**Without Docker** — you need Postgres running and a DB named `spool`:

```bash
export DATABASE_URL="postgres://user:pass@localhost:5432/spool?sslmode=disable"
go mod tidy && go build -o bin/spool ./cmd/spool
./bin/spool
```

Default config path is `configs/indexer.yaml`; override with `CONFIG_PATH=/path/to/config.yaml`.

### 3. Query indexed events

Connect to Postgres and read from `indexer_events`:

```bash
docker compose exec postgres psql -U spool -d spool -c "SELECT * FROM indexer_events ORDER BY block_number DESC LIMIT 10;"
```

Columns include: `chain_id`, `block_number`, `address`, `event_name`, `decoded` (JSON), `tx_hash`, etc.

---

## Features

- **Production-grade**: Reorg-safe processing, retry with backoff, automatic range shrinking on RPC limits, and idempotent sinks. Built for reliability.
- **Fast & efficient**: Batched RPC (configurable chunk size), parallel fetchers, and filter-at-source (only requested contracts and topics). Tunable for throughput.
- **Scalable**: Multi-chain from day one, pluggable sink interface, and cursor per chain. Scale by adding chains or tuning `fetcher_concurrency` and `backfill_chunk_size`.
- **Config-only**: Add chains, RPC URLs, and contracts in YAML; no code change to index new contracts.
- **Reorg-safe**: Confirmation depth and block-hash window with rollback on reorg.
- **Pluggable**: Postgres sink included; pipeline (Planner → Fetcher → Arbiter) is extensible.

See [docs/INDEXER_RESEARCH.md](docs/INDEXER_RESEARCH.md) for design and [docs/USAGE.md](docs/USAGE.md) for detailed usage and testing.

---

## Config reference

| Field | Description |
|-------|-------------|
| `chains[].id` | Unique chain label (e.g. `ethereum`, `arbitrum`) |
| `chains[].chain_id` | EVM chain ID |
| `chains[].rpc_url` | HTTP/HTTPS RPC endpoint |
| `chains[].confirmation_depth` | Blocks behind tip before indexing (default 12) |
| `chains[].contracts[].address` | Contract address to index |
| `chains[].contracts[].topics` | Optional list of event topic0 hashes |
| `indexer.backfill_chunk_size` | Max blocks per RPC batch (e.g. 2000) |
| `indexer.fetcher_concurrency` | Parallel fetcher workers |

Full example: [configs/indexer.example.yaml](configs/indexer.example.yaml).

---

## Project layout

- `cmd/spool` — main binary.
- `internal/config` — config load.
- `internal/chain` — RPC client.
- `internal/checkpoint` — cursor and reorg window (Postgres).
- `internal/decoder` — ABI decoder and router.
- `internal/sink` — write/rollback (Postgres).
- `internal/processor` — Planner, Fetcher, Arbiter.
- `configs/` — YAML config and example.
- `docs/` — design and usage.

---

## Extending

- **New events**: Add ABIs and register decoders in `cmd/spool/main.go` (e.g. by topic count or address).
- **New chains**: Add another entry under `chains` in your config.
- **New sink**: Implement the `sink.Sink` interface and wire it in.

---

## References

- [docs/USAGE.md](docs/USAGE.md) — how to run, test, and verify the indexer.
- [docs/INDEXER_RESEARCH.md](docs/INDEXER_RESEARCH.md) — design and industry patterns.
- [docs/RESEARCH.md](docs/RESEARCH.md) — project context and options.
