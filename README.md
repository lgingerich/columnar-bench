# columnar-bench

DataFusion-based **TPC-H**, **ClickBench**, **SearchBench**, and **Blockchain (Ethereum)** benchmark suite comparing columnar file formats:

| Format | Encoding / Compression | Runner |
|---|---|---|
| `parquet-snappy` | Parquet default encodings (dictionary enabled) + Snappy | `df-parquet-vortex` (DataFusion 56 + Arrow 60.2) |
| `parquet-zstd` | Parquet default encodings (dictionary enabled) + Zstd | `df-parquet-vortex` (DataFusion 56 + Arrow 60.2) |
| `parquet-frse` | Parquet `Encoding::FRSE` on all string/binary columns (dictionary disabled) + `UNCOMPRESSED` | `df-parquet-vortex` (DataFusion 56 + patched `arrow-rs` `frse-encoding`) |
| `parquet-frse-zstd` | Parquet `Encoding::FRSE` on all string/binary columns (dictionary disabled) + Zstd | `df-parquet-vortex` (DataFusion 56 + patched `arrow-rs` `frse-encoding`) |
| `parquet-frse-hybrid` | Parquet `Encoding::FRSE` (`UNCOMPRESSED`, dictionary disabled) on string/binary columns + Zstd on numeric/other columns | `df-parquet-vortex` (DataFusion 56 + patched `arrow-rs` `frse-encoding`) |
| `vortex` | Local Vortex (`vortex-datafusion` + `scan_v2`, `FrseScheme` excluded) | `df-parquet-vortex` (DataFusion 56 + Arrow 60.2) |
| `vortex-frse` | Local Vortex (`vortex-frse` enabled in BtrBlocks + `scan_v2`) | `df-parquet-vortex` (DataFusion 56 + Arrow 60.2) |
| `lance` | Lance v15.0 | `df-lance` (DataFusion 55 + Arrow 59.3) |

> **Why two runners?** `df-parquet-vortex` handles all Parquet and Vortex formats (including FRSE) on a single shared DataFusion 56 + Arrow 60.2 + local Vortex (`scan_v2`) stack, while `df-lance` targets `lance 15.0` (DataFusion 55 / Arrow 59.3) to avoid version conflicts.

## Quick Start

### 1. Build runners (release)

```bash
python3 bench.py build
```

### 2. TPC-H (requires `tpchgen-cli`)

```bash
# Generate SF=1 and convert to all 8 formats
python3 bench.py prepare tpch --sf 1

# Run all 22 TPC-H queries (1 warmup + 3 timed iterations)
python3 bench.py run tpch --sf 1 --warmup 1 --iterations 3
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

### 4. Blockchain (Ethereum `blocks`, `transactions`, `logs`)

```bash
# Fetch active Parquet files from Cloudflare R2 (via Infisical) into data/blockchain/raw/
infisical run --silent --projectId f22b47bc-a427-4ed1-9ed9-c93b5b04e6ea --env prod -- \
  uv run --with deltalake --with boto3 --with pyarrow python3 scripts/fetch_blockchain.py \
  --chain ethereum --block-ranges 3692,3693 --out-dir data/blockchain/raw

# Convert to all 9 formats
python3 bench.py prepare blockchain

# Run all 20 Blockchain queries
python3 bench.py run blockchain --warmup 1 --iterations 3
```

### 5. Re-print comparison table from saved results

```bash
python3 bench.py report results/tpch-sf1
```

## Notes

- For `parquet-frse`, `parquet-frse-zstd`, and `parquet-frse-hybrid`, every leaf column with Arrow type `Utf8`, `LargeUtf8`, `Utf8View`, `Binary`, `LargeBinary`, or `BinaryView` is written with `Encoding::FRSE` and dictionary encoding disabled (`parquet-frse-hybrid` leaves those FRSE columns `UNCOMPRESSED` while applying Zstd to all other columns).
- For ClickBench, conversion passes `--binary-as-string` so binary string columns in `hits.parquet` are stored as `Utf8` consistently across all formats, and the query runner creates the canonical `hits` view casting `EventDate` to `DATE`.
- `bench.py run` automatically checks that every format returns the exact same row count per query as the `parquet-zstd` baseline.
