# columnar-bench

DataFusion-based **TPC-H**, **ClickBench**, **SearchBench**, and **Blockchain (Ethereum)** benchmark suite comparing columnar file formats (see [RESULTS.md](RESULTS.md) for current numbers):

| Format | Encoding / Compression | Runner |
|---|---|---|
| `parquet-zstd` | Parquet default encodings (dictionary enabled) + Zstd | `df-parquet` (DataFusion 56 + patched `arrow-rs` `frse-encoding`) |
| `parquet-frse` | Parquet `Encoding::FRSE` on all string/binary columns (dictionary disabled) + `UNCOMPRESSED` | `df-parquet` (DataFusion 56 + patched `arrow-rs` `frse-encoding`) |
| `parquet-frse-zstd` | Parquet `Encoding::FRSE` on all string/binary columns (dictionary disabled) + Zstd | `df-parquet` (DataFusion 56 + patched `arrow-rs` `frse-encoding`) |
| `parquet-frse-hybrid` | Parquet `Encoding::FRSE` (`UNCOMPRESSED`, dictionary disabled) on string/binary columns + Zstd on numeric/other columns | `df-parquet` (DataFusion 56 + patched `arrow-rs` `frse-encoding`) |
| `vortex` | Local Vortex (`vortex-datafusion` + `scan_v2`, `FrseScheme` excluded) | `df-vortex` (DataFusion 56 + Arrow 60.2) |
| `vortex-frse` | Local Vortex (`vortex-frse` enabled in BtrBlocks + `scan_v2`) | `df-vortex` (DataFusion 56 + Arrow 60.2) |
| `lance` | Lance v15.0 | `df-lance` (DataFusion 55 + Arrow 59.3) |

> **Why three runners?** Each format family (`df-parquet`, `df-vortex`, `df-lance`) lives in its own Cargo root so it can independently pin its own DataFusion, Arrow, and format crate versions (or local patches) without cross-format dependency conflicts. Shared benchmark scaffolding lives in `runners/bench-common`.

## Quick Start

### 1. Build runners (release)

`runners/df-parquet/Cargo.toml` points at the patched `arrow-rs` (`frse-encoding`) worktree, and `runners/df-vortex/Cargo.toml` points at the local `vortex` checkout.

```bash
python3 bench.py build
```

### 2. TPC-H (requires `tpchgen-cli`)

```bash
# Generate SF=10 and convert to all 7 formats (in parallel by default; use -j 1 for sequential)
python3 bench.py prepare tpch --sf 10

# Run all 22 TPC-H queries (1 warmup + 3 timed iterations)
python3 bench.py run tpch --sf 10 --warmup 1 --iterations 3
```

### 3. ClickBench

```bash
# Download hits.parquet (~14 GB) or pass --source /path/to/hits.parquet
python3 bench.py prepare clickbench
# Or with an existing local file:
python3 bench.py prepare clickbench --source /path/to/hits.parquet

# Run all 43 ClickBench queries
python3 bench.py run clickbench --warmup 1 --iterations 3
```

### 4. SearchBench (100M OpenTelemetry log rows)

```bash
# Stream and slice the first 100M rows from text_bench/part_000.parquet and convert to all 7 formats
python3 bench.py prepare searchbench --rows 100000000

# Run all 66 SearchBench queries
python3 bench.py run searchbench --rows 100000000 --warmup 1 --iterations 3
```

### 5. Blockchain (Ethereum `blocks`, `transactions`, `logs`)

```bash
# Fetch active Parquet files from Cloudflare R2 (via Infisical) into data/blockchain/raw/
infisical run --silent --projectId f22b47bc-a427-4ed1-9ed9-c93b5b04e6ea --env prod -- \
  uv run --with deltalake --with boto3 --with pyarrow python3 scripts/fetch_blockchain.py \
  --chain ethereum --block-ranges 3692,3693 --out-dir data/blockchain/raw

# Convert to all 7 formats
python3 bench.py prepare blockchain

# Run all 20 Blockchain queries
python3 bench.py run blockchain --warmup 1 --iterations 3
```

### 6. Re-print comparison table from saved results

```bash
python3 bench.py report results/tpch-sf10
```

## Notes

- For `parquet-frse`, `parquet-frse-zstd`, and `parquet-frse-hybrid`, every leaf column with Arrow type `Utf8`, `LargeUtf8`, `Utf8View`, `Binary`, `LargeBinary`, or `BinaryView` is written with `Encoding::FRSE` and dictionary encoding disabled (`parquet-frse-hybrid` leaves those FRSE columns `UNCOMPRESSED` while applying Zstd to all other columns).
- For ClickBench, conversion passes `--binary-as-string` so binary string columns in `hits.parquet` are stored as `Utf8` consistently across all formats, and the query runner creates the canonical `hits` view casting `EventDate` to `DATE`.
- `bench.py prepare` converts formats in parallel by default (`-j/--jobs` defaults to `min(formats, cpu_count)`); pass `-j 1` to convert sequentially.
- `bench.py run` runs formats sequentially and automatically checks that every format returns the exact same row count per query as the `parquet-zstd` baseline.
