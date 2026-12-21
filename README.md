# columnar-bench

DataFusion-based **TPC-H**, **ClickBench**, **SearchBench**, **Blockchain (Ethereum)**, and **JSONBench (Bluesky)** benchmark suite comparing columnar file formats and string encodings (see [RESULTS.md](RESULTS.md) for current numbers and [experiments/README.md](experiments/README.md) for experiment definitions).

## Quick Start

The CLI has 3 commands — `prepare`, `run`, and `report` — all driven by declarative experiment specs in `experiments/*/experiment.json`:

```bash
# List all commands, available experiments, datasets, and variants
cargo run --release -- --help

# 1. Build required runners + convert any missing datasets (skips existing unless --force)
cargo run --release -- prepare core-formats

# 2. Run benchmarks (reuses existing canonical results unless --force) and export tables
cargo run --release -- run core-formats

# 3. Re-print tables & export Markdown/CSV from saved results (instant)
cargo run --release -- report core-formats
```

Filter to specific datasets, variants, or queries on any command:

```bash
cargo run --release -- prepare parquet-string-encodings --datasets tpch,clickbench
cargo run --release -- prepare core-formats --datasets jsonbench --rows 1000000
cargo run --release -- run pushdown-ablation --datasets clickbench --queries 20,21,22,27
cargo run --release -- run core-formats --variants parquet-frse-hybrid --force
```

## Formats & Runners

| Format | Encoding / Compression | Runner |
|---|---|---|
| `parquet-zstd` | Parquet default encodings (dictionary enabled) + Zstd | `df-parquet` (DataFusion 56 + patched `lgingerich/datafusion` & `lgingerich/arrow-rs`) |
| `parquet-frse` | Parquet `Encoding::FRSE` on string/binary + `DELTA_BINARY_PACKED` on ints/dates/times/timestamps/decimals(≤18) + `ALP` on floats/doubles (dictionary enabled) + `UNCOMPRESSED` | `df-parquet` |
| `parquet-frse-zstd` | Parquet `Encoding::FRSE` on string/binary columns (dictionary enabled) + Zstd | `df-parquet` |
| `parquet-frse-hybrid` | Parquet `Encoding::FRSE` (`UNCOMPRESSED`, dictionary enabled) on string/binary columns + Zstd on numeric/other columns | `df-parquet` |
| `parquet-fsst` / `parquet-fsst-hybrid` | Parquet `Encoding::FSST` on string/binary columns (dictionary enabled) + `UNCOMPRESSED` / Zstd on numeric cols | `df-parquet` |
| `parquet-onpair` / `parquet-onpair-hybrid` | Parquet `Encoding::ONPAIR` on string/binary columns (dictionary enabled) + `UNCOMPRESSED` / Zstd on numeric cols | `df-parquet` |
| `vortex` | Local Vortex (`vortex-datafusion` + `scan_v2`, `FrseScheme` excluded) | `df-vortex` (DataFusion 56 + Arrow 60.2) |
| `vortex-frse` | Local Vortex (`vortex-frse` enabled in BtrBlocks + `scan_v2`) | `df-vortex` |
| `lance` | Lance v15.0 | `df-lance` (DataFusion 55 + Arrow 59.2) |

> **Why separate runner crates?** Each format family (`runners/df-parquet`, `runners/df-parkay`, `runners/df-vortex`, `runners/df-lance`, `runners/df-fetch`) has its own `[workspace]` so it can independently pin its own DataFusion, Arrow, and format crate versions (or local patches) without cross-format dependency conflicts. Shared benchmark scaffolding lives in `runners/bench-common`.

## Notes

- All experiments share **one canonical data pool** (`data/<dataset>/<format>/`) and **one canonical result pool** (`results/<dataset>/<result_key>.json`), so overlapping baselines (`parquet-zstd`, `parquet-frse-hybrid`, etc.) are never duplicated.
- `prepare` automatically builds required runners (`df-parquet`, `df-vortex`, `df-lance`, and `df-fetch` when raw SearchBench/Blockchain/JSONBench files are missing) and converts formats in parallel (`-j 1` for sequential). Pass `--rows <N>` to override the row cap for `jsonbench` or `searchbench` (e.g. `--rows 100000` for a fast local sample or `--rows 10000000` for the default 10M-row JSONBench scale).
- For Blockchain raw data from Cloudflare R2, run `prepare` under Infisical so `S3_ENDPOINT`, `S3_ACCESS_KEY_ID`, and `S3_SECRET_ACCESS_KEY` are set.
- `run` executes formats sequentially, verifies 100% matching row counts against the baseline, and stamps git/runtime provenance into each result JSON. Partial `--queries` runs write to `results/experiments/<exp>/partial/` so they never overwrite full canonical results.
