# AGENTS.md

Guidance for AI coding agents working in `columnar-bench`.

## Benchmarking on AWS (`spotbench` Skill)

When asked to run benchmarks on dedicated cloud hardware (or for clean, low-noise numbers without competing with local work), use the global **`spotbench`** skill (`~/.agents/skills/spotbench/SKILL.md`) and the `spotbench` CLI (`AWS_PROFILE=spotbench`).

### Profile Selection for `columnar-bench`

- **`mem` *(default)* — `m8gd.4xlarge` (16c, 64 GiB, 950 GB NVMe):** ClickBench, TPC-H, SearchBench, Blockchain, and `prepare` conversions.
- **`large` — `c8gd.8xlarge` (32c, 64 GiB, 1,900 GB NVMe):** Full multi-suite sweeps or heavy parallel `prepare`.
- **`standard` — `c8gd.4xlarge` (16c, 32 GiB, 950 GB NVMe):** Smaller suites or fast release builds.
- **`micro` — `c8gd.xlarge` (4c, 8 GiB, 237 GB NVMe, with `--pin-core`):** Single-threaded microbenchmarks.

### Running `columnar-bench` via `spotbench`

1. **Durable S3 Store (`s3://spotbench-cache-usw2-844072281796/` in `us-west-2`):**
   - `datasets/<tag>/raw/` — permanent raw source Parquet files (`tpch-sf10`, `blockchain`, `searchbench-30m`, `clickbench`, `jsonbench-10m`)
   - `datasets/<tag>/<format>/` + `convert-<format>.json` + `meta-<format>.txt` — permanent prepared format datasets, validated against `Cargo.lock` git SHAs (reused automatically when SHAs match; reconverted & uploaded when `frse`/`arrow-rs`/`vortex` change)
   - `sccache/bins/aarch64/<name>-<hash>` — prebuilt ARM64 release binaries (30-day expiry; ~2s pull vs. ~17m cold build)
   - `runs/<sweep_id>/` — permanent sweep archive (`experiments/`, `locks/`, `convert/`, live per-variant checkpointed `results/`, and final `summary.md`/CSVs/SVGs/`report.html`)
   - `sccache/` — shared Rust build cache (30-day expiry)

2. **Dependencies (`df-parquet`, `df-parkay`, `df-vortex`):**
   - `runners/df-parquet/Cargo.toml`, `runners/df-parkay/Cargo.toml`, and `runners/df-vortex/Cargo.toml` point directly at remote GitHub branches (`lgingerich/datafusion` `frse-encoding`, `lgingerich/arrow-rs` `frse-encoding`, `lgingerich/parkay` `main`, and `lgingerich/vortex` `frse-encoding`, which in turn point at `lgingerich/frse` `main`), so `columnar-bench` builds cleanly on Linux AWS runners without syncing sibling repos.
   - If you are benchmarking **unpushed** local changes in `datafusion`, `arrow-rs`, `parkay`, `vortex`, or `frse`, push your branch first (and update the corresponding `Cargo.lock`).

3. **Machine provenance (automatic):**
   - `columnar-bench` automatically stamps `provenance.machine` (local vs `aws-ec2`, instance type, AZ, CPU model, cores, RAM, OS/arch) into every result JSON, console summary, `summary.md`, `summary.csv`, and `report.html`.
   - `spotbench` exports `SPOTBENCH_INSTANCE_TYPE`, `SPOTBENCH_AZ`, `SPOTBENCH_REGION`, and `SPOTBENCH_INSTANCE_ID` automatically on every remote run.

4. **Parallel remote sweep *(recommended, ~14 min e2e, resumable & S3-backed)*:**
   `columnar-bench sweep` automatically handles `caffeinate -is` on macOS, checks S3 for prebuilt binaries (running a single Phase 0 builder if any are missing), fans out balanced dataset shards onto pinned `--instance-type m8gd.4xlarge` Spot workers (keeping all variants of each dataset on one physical host), verifies `terminated: true` on every receipt, and generates unified local reports + S3 sync:
   ```bash
   cargo run --release -- sweep <sweep-id>
   # Preview shard plan & S3 binary cache without launching instances:
   cargo run --release -- sweep <sweep-id> --dry-run
   # Custom subset or 1-instance-per-dataset mode:
   cargo run --release -- sweep <sweep-id> --datasets tpch,clickbench --strategy per-dataset
   ```

5. **Single-instance remote sweep (legacy / serial):**
   Always wrap `spotbench run` with `caffeinate -is` on macOS so idle sleep does not drop the SSH-over-SSM session:
   ```bash
   AWS_PROFILE=spotbench caffeinate -is spotbench run \
     --profile mem \
     --ttl 240 \
     --repos columnar-bench \
     --collect /nvme/work/columnar-bench/results \
     --out ./spotbench-results/<sweep-id> \
     -- bash experiments/run-all.sh tpch,blockchain,searchbench,clickbench,jsonbench <sweep-id>
   ```
   - `experiments/run-all.sh` automatically pulls/pushes prebuilt binaries, raw + prepared datasets, and live per-variant result checkpoints in S3. Re-running with the same `<sweep-id>` resumes cleanly after any Spot reclamation.
   - Pass a subset of datasets (e.g. `tpch,blockchain` or `clickbench`) as the first arg for faster targeted sweeps.
   - `spotbench` automatically sets `CARGO_TARGET_DIR=/nvme/target`, `TMPDIR=/nvme/tmp`, `RUSTC_WRAPPER=sccache` (shared S3 cache), `mold`, and Graviton4 `target-cpu=neoverse-v2`.

6. **Required reporting & teardown check:**
   - `spotbench run` terminates the Spot instance immediately on completion or signal (backed by a 5-minute idle watchdog and 5-minute cloud reaper).
   - Always report back: benchmark metrics, collected artifact path, `instance_type`, `availability_zone`, `duration_seconds`, `estimated_cost_usd`, and `terminated: true` from the JSON receipt (if `terminated` is ever `false`, immediately run `AWS_PROFILE=spotbench spotbench kill <instance_id>`).
