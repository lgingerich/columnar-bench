# Parquet String Encoding Shootout (FRSE vs FSST vs OnPair)

Evaluates **FRSE** against alternative Parquet string encodings (**FSST** and **OnPair**) on the same DataFusion 56 + `arrow-rs` (`feat/parquet-string-encodings`) stack, defined in [experiment.json](experiment.json).

## Formats

| Format | String / Binary Columns | Other Columns | Dictionary (`RLE_DICTIONARY`) |
|---|---|---|---|
| `parquet-zstd` | Default + Zstd | Zstd | Enabled |
| `parquet-frse-hybrid` | `Encoding::FRSE` + `UNCOMPRESSED` | Zstd | Disabled |
| `parquet-fsst-hybrid` | `Encoding::FSST` + `UNCOMPRESSED` | Zstd | Enabled |
| `parquet-onpair-hybrid` | `Encoding::ONPAIR` + `UNCOMPRESSED` | Zstd | Enabled |

## Running

```bash
# Build df-parquet and prepare only missing hybrid datasets (reuses parquet-zstd & parquet-frse-hybrid)
cargo run --release -- prepare parquet-string-encodings

# Run missing variants and export Markdown + CSV tables
cargo run --release -- run parquet-string-encodings

# Re-print and export report from saved results
cargo run --release -- report parquet-string-encodings
```
