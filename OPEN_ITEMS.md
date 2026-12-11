# Open Architectural & Performance Items

Long-term design and optimization items identified during cross-benchmark cumulative profiling (ClickBench, SearchBench 100M, TPC-H SF=10, Blockchain) that merit deeper investigation or broader architectural work.

---

## 1. Principled Cost Model for FRSE Anchor Encoding Gates (`frse`)
- **Location:** `frse/crates/frse/src/block/page/encode.rs` (`select_whole_dict_anchor_wire`, `select_whole_dict_symbol_candidate`)
- **Current state:** Deterministic byte-ratio gates are used to pick between `Flat`, `FrontCoded16`, `SymbolFlat`, and `FrontCodedSymbol16`:
  - `FrontCoded16` vs `Flat`: requires `>= 12%` wire-size savings
  - `Symbol` vs `FrontCoded16`: requires `>= 8%` savings
  - `FrontCodedSymbol16` vs `SymbolFlat`: requires `>= 10%` savings
- **Open question:** Those percentages (`12%`, `8%`, `10%`) are empirically chosen constants rather than derived from a hardware/workload cost model. Ideally, an extra decode stage should win only when `bytes_saved / effective_io_bandwidth > extra_decode_cpu_time` (a Pareto frontier across local NVMe, object store / S3, and warm OS page cache).
- **Next step:** Sweep these thresholds (and/or formulate an explicit `bytes_saved` vs. `decode_cost_per_byte` model parameterized by target I/O tier) across ClickBench, SearchBench, TPC-H, and Blockchain to verify whether `12% / 8% / 10%` are near-optimal or should be adjusted / made configurable.

## 2. Compressed-Domain Predicate Pushdown in DataFusion + Parquet (`datafusion-datasource-parquet` + `arrow-rs/parquet`)
- **Location:** `arrow-rs/parquet/src/arrow/arrow_reader/filter.rs` (`ArrowPredicate`) and DataFusion's `datafusion-datasource-parquet`
- **Current state:** `ArrowPredicate::evaluate(&mut self, batch: RecordBatch)` is an opaque black-box trait that requires materializing Arrow `RecordBatch`es before evaluating `RowFilter` predicates. As a result, on SearchBench 100M `parquet-frse`, ~68% of total CPU is spent running `aho_corasick` / `regex_automata` over 100M materialized `StringView` rows even though `FrsePage` already implements `page.prune()` and `page.filter()` (`=`, `IN`, `LIKE`, `ILIKE`, `starts_with`, `contains`, ranges).
- **Next step:** Explore either (a) a custom `FileOpener` / patched `datafusion-datasource-parquet` that lowers simple string predicates to `FrsePage::prune()` / `FrsePage::filter()` to produce a `RowSelection` before materialization, or (b) dictionary-preserving filter evaluation for `WholeDictionary` FRSE pages.

## 3. BtrBlocks Scheme Selection: Compression Ratio vs. Query Pushdown (`vortex-btrblocks`)
- **Location:** `vortex/vortex-btrblocks/src/schemes/string/frse.rs` vs `onpair.rs`
- **Current state:** Even with default `CodecConfig` (`symbols_max = 4096`, `train_rounds = 4`), BtrBlocks selects strictly by smallest compressed sample size. `OnPair` still wins `ClickBench` (84.7% of string bytes) and `SearchBench.Body` (51.4%), despite `Frse` supporting compressed-domain `LIKE` and comparison pushdown that `OnPair` lacks.
- **Next step:** Benchmark forced-FRSE vs. `OnPair` on ClickBench (`URL`, `Title`, `SearchPhrase`) and SearchBench (`Body`) to measure the actual size-vs-query-speed tradeoff and decide whether BtrBlocks or FRSE compression ratio on natural text/URLs should be improved.

## 4. Vortex `pread` I/O Granularity on Multi-Chunk Datasets (`vortex-io`)
- **Location:** `vortex-io` (`read_file_range`)
- **Current state:** Cold/first-run profiling of `blockchain / vortex-frse` showed ~75% of active samples in `pread` syscalls across 7,527 segments.
- **Next step:** Investigate Vortex segment coalescing, target chunk size, or `mmap` read paths for local NVMe workloads.

## 5. Untrusted Parquet FRSE Page Validation Trust Boundary (`arrow-rs/parquet`)
- **Location:** `arrow-rs/parquet/src/encodings/decoding/frse_decoder.rs` (`open_frse_page`)
- **Current state:** `open_frse_page` uses `FrseBuf::open_trusted(data)`, which skips inner-section validation (e.g., `MiniBlockIdsView` IDs `< dictionary_count`, `FrontCodedSymbol16` `quarter_fc_bytes`). A corrupt or untrusted Parquet FRSE page can panic with index-out-of-bounds during decode (`gather_views_range`, `FrseByteViewDictCache::Lazy`, or `FrontCodedSymbol16AnchorView::decode_all_groups`).
- **Next step:** Match `arrow-rs`'s untrusted-page contract by switching to `FrseBuf::open(data, &DecodeOptions::default())` or gating `open_trusted` on verified Parquet page CRCs.
