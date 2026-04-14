# Kudu Data Ingestion Examples

This directory contains the C++ native ingest pipeline for loading the
ClickHouse `hits` TSV dataset into Apache Kudu, plus a Docker-based
observability stack for Prometheus and Grafana.

## Recommended Workflow

Use the `examples/ingest` Makefile with Docker Compose. It orchestrates:

- Kudu master + tservers
- Prometheus + Grafana + Pushgateway
- C++ ingest container (`cpp/kudu_insert`)

## Quick Start

1. Update `examples/ingest/docker/.env` to point at your dataset.
2. Run:

```bash
cd examples/ingest
make up
make ingest-cpp
```

3. Open:
   - Prometheus: `http://localhost:${PROMETHEUS_PORT}`
   - Grafana: `http://localhost:${GRAFANA_PORT}`
   - Pushgateway: `http://localhost:${PUSHGATEWAY_PORT}`

Batch runs (`make ingest-cpp`, `make ingest-all`, and matrix benchmarks) push
final metrics to Pushgateway by default. `make ingest-cpp-bg` keeps the ingest
process running and exposes `/metrics` for live scrape/debug sessions.
`make ingest-cpp` also recreates `default.hits` before each run so repeat smoke
tests do not fail with duplicate-key flush errors.

## Common Make Targets

```bash
cd examples/ingest
make up                   # Start Kudu + monitoring stack
make ingest-cpp           # One-shot ingest run (recreates default.hits, pushes metrics)
make ingest-cpp-bg        # Background ingest for live /metrics scraping
make benchmark-cpp-matrix # Parameter sweep benchmark
make down                 # Stop and remove containers/volumes
```

## Project Layout

- `cpp/` - C++ native ingest client, build files, and detailed usage docs.
- `docker/` - Compose stack, Prometheus/Grafana provisioning, environment
  defaults.
- `Makefile` - High-level orchestration commands for local runs.

For ingest flags, schema details, and native build instructions, see
`cpp/README.md`.

## Data Format

The ingest client expects TSV input with:

- No header row
- Exactly 105 columns per row
- Tab (`\t`) delimiter
- Column order matching the ClickHouse hits schema

See `cpp/README.md` for the full schema and exact column order.

## Getting Sample Data

Download the ClickHouse-compatible hits dataset and build smaller samples for
local iteration:

```bash
cd examples/ingest
./scripts/prepare_dataset.sh                         # full file + 100k/10M samples
./scripts/prepare_dataset.sh --samples "1000 100000" # other sample sizes
./scripts/prepare_dataset.sh --chunks 4              # also split for parallel loaders
```

The script checks the size and SHA-256 of the download and the row count of
every file it creates. Rerunning it only does the steps that are missing.
The full download is about 16 GB and needs about 100 GB of free disk once
unzipped with the default samples.

The files go to `examples/ingest/data/` by default, which is where
`docker/.env` looks. Pick the file to load with `INGEST_TSV_FILE` (or point
`INGEST_DATA_DIR` somewhere else).

