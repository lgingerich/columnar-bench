# Experiments

All declarative experiments share **one canonical catalog** ([catalog.json](catalog.json)) defining repo-wide dataset sets and variant configs, **one canonical data pool** (`data/<dataset>/<format>/`), **one canonical result pool** (`results/<dataset>/<result_key>.json`), and the **existing Rust runners** (`runners/df-parquet`, `runners/df-parkay`, `runners/df-vortex`, `runners/df-lance`). Each `experiments/<name>/experiment.json` simply selects a `dataset_set` and a list of variant IDs via `include`.

## Experiment Catalog

| Experiment | Spec / Docs | Purpose |
|---|---|---|
| `core-formats` | [core-formats/experiment.json](core-formats/experiment.json) | Main 6-format cross-format benchmark: `parquet-zstd`, `parquet-frse*`, `vortex`, `vortex-frse`. |
| `parquet-string-encodings` | [parquet-string-encodings/experiment.json](parquet-string-encodings/experiment.json) · [README](parquet-string-encodings/README.md) | Apples-to-apples Parquet string codec shootout (**FRSE** vs **FSST** vs **OnPair** on `*-hybrid`), including encode MB/s and storage vs. latency tradeoffs. |
| `pushdown-ablation` | [pushdown-ablation/experiment.json](pushdown-ablation/experiment.json) | Isolates compressed-domain predicate pushdown (**ON** vs **OFF**) on `parquet-frse-hybrid` with zero extra disk usage. |
| `parquet-readers` | [parquet-readers/experiment.json](parquet-readers/experiment.json) | Isolates **arrow-rs parquet** vs **Parkay** on `parquet-zstd` & `parquet-frse`, and compares **Parkay + FRSE** against plain **Vortex** and **Vortex + FRSE** on DataFusion 56. |

## Usage

```bash
# See all experiments, datasets, and variants
cargo run --release -- --help

# Build runners + prepare only missing shared formats for an experiment
cargo run --release -- prepare parquet-string-encodings

# Run only missing variants (reuses already-run shared baselines; pass --force to re-run)
cargo run --release -- run pushdown-ablation

# Print summary tables and export Markdown + CSVs to results/experiments/<name>/
cargo run --release -- report core-formats

# Run a parallel S3-backed AWS sweep across sharded Spot instances (~14 min e2e)
cargo run --release -- sweep aws-2026-12-18 --dry-run
cargo run --release -- sweep aws-2026-12-18
```

Each `report <experiment>` writes:
- `results/experiments/<name>/summary.md` — Markdown tables (size, ratio vs. baseline, encode MB/s, total ms, geomean ms, speedup)
- `results/experiments/<name>/summary.csv` — flat summary table for plotting (`matplotlib`, `pgfplots`, etc.)
- `results/experiments/<name>/per_query.csv` — per-query median/min latencies across all datasets and variants
