use std::collections::{BTreeSet, VecDeque};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};

use crate::{exp, fmt_duration, log_status};

const DEFAULT_DATASETS: &str = "tpch,blockchain,jsonbench,clickbench,searchbench";
const DEFAULT_S3_BUCKET: &str = "spotbench-cache-usw2-844072281796";
const DEFAULT_EXPERIMENTS: &[&str] = &[
    "core-formats",
    "parquet-string-encodings",
    "pushdown-ablation",
    "parquet-readers",
];

#[derive(Copy, Clone, Debug, ValueEnum, PartialEq, Eq)]
pub enum ShardStrategy {
    /// Bin-pack datasets into balanced ~11-14 min shards (1 host per dataset)
    Auto,
    /// One Spot worker per dataset
    PerDataset,
    /// Single Spot worker running all datasets sequentially
    Single,
}

pub struct SweepOpts {
    pub sweep_id: String,
    pub datasets: String,
    pub experiments: Option<String>,
    pub strategy: ShardStrategy,
    pub max_parallel: usize,
    pub profile: String,
    pub instance_type: Option<String>,
    pub builder_profile: String,
    pub aws_profile: String,
    pub bucket: Option<String>,
    pub region: Option<String>,
    pub ttl: u32,
    pub retries: usize,
    pub out_dir: Option<PathBuf>,
    pub prepare_only: bool,
    pub force: bool,
    pub dry_run: bool,
}

#[derive(Debug, Clone, Serialize)]
struct Shard {
    name: String,
    datasets: Vec<String>,
    est_minutes: f64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct SpotbenchReceipt {
    run_id: Option<String>,
    profile: Option<String>,
    instance_id: Option<String>,
    instance_type: Option<String>,
    availability_zone: Option<String>,
    region: Option<String>,
    spot_price_usd_per_hr: Option<f64>,
    duration_seconds: Option<u64>,
    estimated_cost_usd: Option<f64>,
    exit_code: Option<i32>,
    terminated: Option<bool>,
    termination_error: Option<String>,
    error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
struct WorkerOutcome {
    shard: String,
    datasets: Vec<String>,
    skipped: bool,
    attempts: usize,
    success: bool,
    wall_secs: f64,
    receipt: Option<SpotbenchReceipt>,
    error: Option<String>,
}

struct CaffeinateGuard(Option<Child>);

impl CaffeinateGuard {
    fn start() -> Self {
        if !cfg!(target_os = "macos") {
            return Self(None);
        }
        let pid = std::process::id().to_string();
        let child = Command::new("caffeinate")
            .args(["-is", "-w", &pid])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .ok();
        Self(child)
    }
}

impl Drop for CaffeinateGuard {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn canonical_dataset_name(raw: &str) -> String {
    match raw.trim() {
        "tpch-sf10" => "tpch".to_string(),
        "searchbench-30m" | "searchbench-100m" => "searchbench".to_string(),
        "jsonbench-10m" => "jsonbench".to_string(),
        other => other.to_string(),
    }
}

fn dataset_tag_str(ds: &str) -> String {
    match ds {
        "tpch" | "tpch-sf10" => "tpch-sf10".to_string(),
        "blockchain" => "blockchain".to_string(),
        "searchbench" | "searchbench-30m" => "searchbench-30m".to_string(),
        "clickbench" => "clickbench".to_string(),
        "jsonbench" | "jsonbench-10m" => "jsonbench-10m".to_string(),
        other => other.to_string(),
    }
}

/// Estimated all-9-variants query duration (minutes) on m8gd.4xlarge.
fn est_dataset_minutes(ds: &str) -> f64 {
    match ds {
        "tpch" | "tpch-sf10" => 3.0,
        "blockchain" => 2.8,
        "jsonbench" | "jsonbench-10m" => 8.3,
        "clickbench" => 11.8,
        "searchbench" | "searchbench-30m" => 11.0,
        _ => 10.0,
    }
}

fn plan_shards(datasets: &[String], strategy: ShardStrategy, max_parallel: usize) -> Vec<Shard> {
    if datasets.is_empty() {
        return Vec::new();
    }
    match strategy {
        ShardStrategy::Single => {
            let est: f64 = datasets.iter().map(|d| est_dataset_minutes(d)).sum();
            vec![Shard {
                name: "shard-1".to_string(),
                datasets: datasets.to_vec(),
                est_minutes: est,
            }]
        }
        ShardStrategy::PerDataset => datasets
            .iter()
            .enumerate()
            .map(|(i, ds)| Shard {
                name: format!("shard-{}-{ds}", i + 1),
                datasets: vec![ds.clone()],
                est_minutes: est_dataset_minutes(ds),
            })
            .collect(),
        ShardStrategy::Auto => {
            // Longest Processing Time (LPT) bin-packing targeting ~14.5 min per shard
            // (anchored by the heaviest dataset, e.g. clickbench ~11.8m), keeping every
            // dataset intact on a single physical host for apples-to-apples comparisons.
            let mut items: Vec<(String, f64)> = datasets
                .iter()
                .map(|d| (d.clone(), est_dataset_minutes(d)))
                .collect();
            items.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

            let max_single = items.first().map(|(_, w)| *w).unwrap_or(12.0);
            let target_bin = (max_single * 1.25).max(14.5);
            let max_bins = max_parallel.max(1).min(items.len());

            let mut bins: Vec<(Vec<String>, f64)> = Vec::new();
            for (ds, w) in items {
                // Place into the lightest bin that stays within target_bin, or open a new bin
                // if we haven't reached max_bins; otherwise place into the lightest existing bin.
                let best_fit = bins
                    .iter()
                    .enumerate()
                    .filter(|(_, (_, load))| load + w <= target_bin)
                    .min_by(|a, b| a.1.1.total_cmp(&b.1.1))
                    .map(|(idx, _)| idx);

                if let Some(idx) = best_fit {
                    bins[idx].0.push(ds);
                    bins[idx].1 += w;
                } else if bins.len() < max_bins {
                    bins.push((vec![ds], w));
                } else {
                    let lightest = bins
                        .iter()
                        .enumerate()
                        .min_by(|a, b| a.1.1.total_cmp(&b.1.1))
                        .map(|(idx, _)| idx)
                        .unwrap_or(0);
                    bins[lightest].0.push(ds);
                    bins[lightest].1 += w;
                }
            }

            bins.into_iter()
                .enumerate()
                .map(|(i, (ds_list, est))| {
                    let suffix = if ds_list.len() == 1 {
                        ds_list[0].clone()
                    } else {
                        ds_list.join("-")
                    };
                    Shard {
                        name: format!("shard-{}-{suffix}", i + 1),
                        datasets: ds_list,
                        est_minutes: est,
                    }
                })
                .collect()
        }
    }
}

fn resolve_bucket(explicit: Option<&str>) -> String {
    if let Some(b) = explicit.filter(|s| !s.trim().is_empty()) {
        return b.trim().to_string();
    }
    for key in ["SPOTBENCH_S3_BUCKET", "SCCACHE_BUCKET"] {
        if let Ok(v) = std::env::var(key)
            && !v.trim().is_empty()
        {
            return v.trim().to_string();
        }
    }
    DEFAULT_S3_BUCKET.to_string()
}

fn has_tool(name: &str) -> bool {
    Command::new("which")
        .arg(name)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Computes the exact same 16-char hash as `bin_hash()` in `experiments/run-all.sh`.
fn compute_bin_hash(root: &Path, name: &str) -> Result<String> {
    let globs = match name {
        "columnar-bench" => {
            "Cargo.toml Cargo.lock src/*.rs runners/bench-common/Cargo.toml runners/bench-common/src/*.rs"
        }
        "df-parquet" => {
            "runners/df-parquet/Cargo.toml runners/df-parquet/Cargo.lock runners/df-parquet/src/*.rs runners/bench-common/Cargo.toml runners/bench-common/src/*.rs"
        }
        "df-parkay" => {
            "runners/df-parkay/Cargo.toml runners/df-parkay/Cargo.lock runners/df-parkay/src/*.rs runners/bench-common/Cargo.toml runners/bench-common/src/*.rs"
        }
        "df-vortex" => {
            "runners/df-vortex/Cargo.toml runners/df-vortex/Cargo.lock runners/df-vortex/src/*.rs runners/bench-common/Cargo.toml runners/bench-common/src/*.rs"
        }
        "df-lance" => {
            "runners/df-lance/Cargo.toml runners/df-lance/Cargo.lock runners/df-lance/src/*.rs runners/bench-common/Cargo.toml runners/bench-common/src/*.rs"
        }
        "df-fetch" => {
            "runners/df-fetch/Cargo.toml runners/df-fetch/Cargo.lock runners/df-fetch/src/*.rs"
        }
        _ => bail!("unknown binary name: {name}"),
    };
    let hash_cmd = if has_tool("sha256sum") {
        format!("sha256sum {globs} | sha256sum | cut -c1-16")
    } else {
        format!("shasum -a 256 {globs} | shasum -a 256 | cut -c1-16")
    };
    let out = Command::new("bash")
        .args(["-c", &hash_cmd])
        .current_dir(root)
        .output()
        .with_context(|| format!("computing bin_hash for {name}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        bail!("bin_hash failed for {name}: {stderr}");
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn s3_object_exists(bucket: &str, key: &str, aws_profile: &str) -> bool {
    if has_tool("s5cmd") {
        let uri = format!("s3://{bucket}/{key}");
        return Command::new("s5cmd")
            .args(["ls", &uri])
            .env("AWS_PROFILE", aws_profile)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
    }
    Command::new("aws")
        .args([
            "s3api",
            "head-object",
            "--bucket",
            bucket,
            "--key",
            key,
            "--profile",
            aws_profile,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn s3_cp_to_s3(local: &Path, s3_uri: &str, aws_profile: &str) -> Result<()> {
    let status = if has_tool("s5cmd") {
        Command::new("s5cmd")
            .args(["cp", &local.to_string_lossy(), s3_uri])
            .env("AWS_PROFILE", aws_profile)
            .status()?
    } else {
        Command::new("aws")
            .args([
                "s3",
                "cp",
                &local.to_string_lossy(),
                s3_uri,
                "--profile",
                aws_profile,
                "--only-show-errors",
            ])
            .status()?
    };
    if !status.success() {
        bail!("failed uploading {} -> {s3_uri}", local.display());
    }
    Ok(())
}

fn s3_sync(src: &str, dst: &str, aws_profile: &str) -> Result<()> {
    let status = if has_tool("s5cmd") {
        let src_arg = if src.starts_with("s3://") {
            format!("{}/*", src.trim_end_matches('/'))
        } else {
            format!("{}/*", src.trim_end_matches('/'))
        };
        let dst_arg = format!("{}/", dst.trim_end_matches('/'));
        Command::new("s5cmd")
            .args(["sync", &src_arg, &dst_arg])
            .env("AWS_PROFILE", aws_profile)
            .status()?
    } else {
        Command::new("aws")
            .args([
                "s3",
                "sync",
                src,
                dst,
                "--profile",
                aws_profile,
                "--only-show-errors",
            ])
            .status()?
    };
    if !status.success() {
        bail!("failed syncing {src} -> {dst}");
    }
    Ok(())
}

fn s3_list_keys(bucket: &str, prefix: &str, aws_profile: &str) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    let out = Command::new("aws")
        .args([
            "s3api",
            "list-objects-v2",
            "--bucket",
            bucket,
            "--prefix",
            prefix,
            "--query",
            "Contents[].Key",
            "--output",
            "json",
            "--profile",
            aws_profile,
        ])
        .output();
    if let Ok(o) = out
        && o.status.success()
        && let Ok(Some(arr)) = serde_json::from_slice::<Option<Vec<String>>>(&o.stdout)
    {
        for k in arr {
            keys.insert(k);
        }
    }
    keys
}

fn required_binaries(root: &Path, experiments: &[String]) -> Result<Vec<&'static str>> {
    let mut bins: Vec<&'static str> = vec!["columnar-bench", "df-fetch", "df-parquet"];
    for exp_name in experiments {
        let spec = exp::load_experiment(root, exp_name)?;
        for v in &spec.variants {
            let runner = match v.runner.as_deref() {
                Some("df-parkay") => "df-parkay",
                Some("df-vortex") => "df-vortex",
                Some("df-lance") => "df-lance",
                Some("df-parquet") => "df-parquet",
                Some(other) => bail!("Unknown runner '{other}' in experiment '{exp_name}'"),
                None if v.format == "vortex" || v.format == "vortex-frse" => "df-vortex",
                None if v.format == "lance" => "df-lance",
                None => "df-parquet",
            };
            if !bins.contains(&runner) {
                bins.push(runner);
            }
        }
    }
    Ok(bins)
}

fn expected_result_keys(root: &Path, experiments: &[String]) -> Result<BTreeSet<String>> {
    let mut keys = BTreeSet::new();
    for exp_name in experiments {
        let spec = exp::load_experiment(root, exp_name)?;
        for v in &spec.variants {
            keys.insert(v.result_key());
        }
    }
    Ok(keys)
}

fn shard_is_complete_in_s3(
    bucket: &str,
    sweep_id: &str,
    shard: &Shard,
    expected_keys: &BTreeSet<String>,
    aws_profile: &str,
) -> bool {
    let prefix = format!("runs/{sweep_id}/results/");
    let existing = s3_list_keys(bucket, &prefix, aws_profile);
    for ds in &shard.datasets {
        let tag = dataset_tag_str(ds);
        for rkey in expected_keys {
            let full_key = format!("runs/{sweep_id}/results/{tag}/{rkey}.json");
            if !existing.contains(&full_key) {
                return false;
            }
        }
    }
    true
}

fn read_receipt(path: &Path) -> Option<SpotbenchReceipt> {
    let text = fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

fn ensure_terminated(receipt: &SpotbenchReceipt, aws_profile: &str) {
    if receipt.terminated == Some(false)
        && let Some(id) = &receipt.instance_id
    {
        log_status(&format!(
            "[teardown] WARNING: instance {id} reported terminated=false; running spotbench kill {id}"
        ));
        let _ = Command::new("spotbench")
            .args(["kill", id])
            .env("AWS_PROFILE", aws_profile)
            .status();
    }
}

#[allow(clippy::too_many_arguments)]
fn build_spotbench_args(
    profile: &str,
    instance_type: Option<&str>,
    aws_profile: &str,
    region: Option<&str>,
    ttl: u32,
    out_dir: &Path,
    receipt_path: &Path,
    extra_envs: &[(&str, &str)],
    remote_cmd: &[String],
) -> Vec<String> {
    let mut args = vec![
        "run".to_string(),
        "--profile".to_string(),
        profile.to_string(),
        "--aws-profile".to_string(),
        aws_profile.to_string(),
        "--ttl".to_string(),
        ttl.to_string(),
        "--repos".to_string(),
        "columnar-bench".to_string(),
        "--out".to_string(),
        out_dir.to_string_lossy().to_string(),
        "--receipt".to_string(),
        receipt_path.to_string_lossy().to_string(),
    ];
    if let Some(itype) = instance_type {
        args.push("--instance-type".to_string());
        args.push(itype.to_string());
    }
    if let Some(reg) = region {
        args.push("--region".to_string());
        args.push(reg.to_string());
    }
    for (k, v) in extra_envs {
        args.push("--env".to_string());
        args.push(format!("{k}={v}"));
    }
    args.push("--".to_string());
    args.extend(remote_cmd.iter().cloned());
    args
}

fn run_spotbench_logged(
    root: &Path,
    args: &[String],
    aws_profile: &str,
    log_path: &Path,
) -> Result<bool> {
    if let Some(parent) = log_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let log_file = File::create(log_path)
        .with_context(|| format!("creating log file {}", log_path.display()))?;
    let log_err = log_file.try_clone()?;

    let status = Command::new("spotbench")
        .args(args)
        .current_dir(root)
        .env("AWS_PROFILE", aws_profile)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err))
        .status()
        .context("invoking spotbench")?;

    Ok(status.success())
}

pub fn cmd_sweep(root: &Path, opts: SweepOpts) -> Result<()> {
    let _caffeinate = CaffeinateGuard::start();
    let sweep_start = Instant::now();

    let raw_datasets = if opts.datasets.trim().is_empty() {
        DEFAULT_DATASETS.to_string()
    } else {
        opts.datasets.clone()
    };
    let datasets: Vec<String> = raw_datasets
        .split(',')
        .map(canonical_dataset_name)
        .filter(|s| !s.is_empty())
        .collect();
    if datasets.is_empty() {
        bail!("no datasets specified");
    }

    let experiments: Vec<String> = match opts.experiments.as_deref() {
        Some(raw) if !raw.trim().is_empty() => raw
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        _ => DEFAULT_EXPERIMENTS.iter().map(|s| (*s).to_string()).collect(),
    };
    if experiments.is_empty() {
        bail!("no experiments specified");
    }
    let experiments_csv = experiments.join(",");
    let required_bins = required_binaries(root, &experiments)?;

    let bucket = resolve_bucket(opts.bucket.as_deref());
    let run_s3 = format!("s3://{bucket}/runs/{}", opts.sweep_id);
    let out_dir = opts
        .out_dir
        .clone()
        .unwrap_or_else(|| root.join("spotbench-results").join(&opts.sweep_id));
    let shards = plan_shards(&datasets, opts.strategy, opts.max_parallel);
    let pinned_instance = opts
        .instance_type
        .clone()
        .or_else(|| Some("m8gd.4xlarge".to_string()));

    log_status(&format!(
        "=== Parallel Sweep '{}' ({} experiment(s): [{}], {} dataset(s), {} shard(s), max_parallel={}) ===",
        opts.sweep_id,
        experiments.len(),
        experiments_csv,
        datasets.len(),
        shards.len(),
        opts.max_parallel
    ));
    log_status(&format!(
        "Bucket: s3://{bucket} | Worker hardware: {} (profile={}) | Output: {}",
        pinned_instance.as_deref().unwrap_or("profile-default"),
        opts.profile,
        out_dir.display()
    ));
    for s in &shards {
        log_status(&format!(
            "  • {:<26} datasets=[{}] (est ~{:.1}m)",
            s.name,
            s.datasets.join(","),
            s.est_minutes
        ));
    }

    // Phase 0: Check S3 binary cache for aarch64 release binaries
    let mut missing_bins = Vec::new();
    for &name in &required_bins {
        let h = compute_bin_hash(root, name)?;
        let key = format!("sccache/bins/aarch64/{name}-{h}");
        let exists = s3_object_exists(&bucket, &key, &opts.aws_profile);
        if exists {
            log_status(&format!("[phase-0] cached binary: {name}-{h}"));
        } else {
            log_status(&format!("[phase-0] missing binary: {name}-{h}"));
            missing_bins.push((name, h));
        }
    }

    if opts.dry_run {
        if !missing_bins.is_empty() {
            let names: Vec<&str> = missing_bins.iter().map(|(n, _)| *n).collect();
            println!(
                "\n[dry-run] Phase 0 would launch 1 builder (profile={}) for: {}",
                opts.builder_profile,
                names.join(", ")
            );
        } else {
            println!(
                "\n[dry-run] Phase 0: all {} binaries cached in S3 (0s build gate).",
                required_bins.len()
            );
        }
        println!("\n[dry-run] Phase 1 worker commands:");
        for s in &shards {
            let ds_csv = s.datasets.join(",");
            let shard_out = out_dir.join("shards").join(&s.name);
            let receipt = shard_out.join("spotbench-receipt.json");
            let mut envs = vec![
                ("WORKER_MODE", "1"),
                ("EXPERIMENTS_CSV", experiments_csv.as_str()),
            ];
            if opts.prepare_only {
                envs.push(("PREPARE_ONLY", "1"));
            }
            let cmd = vec![
                "bash".to_string(),
                "experiments/run-all.sh".to_string(),
                ds_csv,
                opts.sweep_id.clone(),
            ];
            let args = build_spotbench_args(
                &opts.profile,
                pinned_instance.as_deref(),
                &opts.aws_profile,
                opts.region.as_deref(),
                opts.ttl,
                &shard_out,
                &receipt,
                &envs,
                &cmd,
            );
            println!("  [{}] spotbench {}", s.name, args.join(" "));
        }
        println!(
            "\n[dry-run] Phase 2 would sync {run_s3}/results -> {} and run local `report` for: {}",
            out_dir.join("results").display(),
            experiments.join(", ")
        );
        return Ok(());
    }

    if !has_tool("spotbench") {
        bail!("`spotbench` CLI not found in PATH");
    }

    fs::create_dir_all(&out_dir)?;

    // Upload experiment specs & Cargo.lock provenance once from coordinator
    log_status(&format!(
        "[phase-0] uploading experiment specs & lockfiles to {run_s3}/"
    ));
    s3_sync(
        &root.join("experiments").to_string_lossy(),
        &format!("{run_s3}/experiments"),
        &opts.aws_profile,
    )?;
    s3_cp_to_s3(
        &root.join("runners/df-parquet/Cargo.lock"),
        &format!("{run_s3}/locks/df-parquet.Cargo.lock"),
        &opts.aws_profile,
    )?;
    if required_bins.contains(&"df-vortex") {
        s3_cp_to_s3(
            &root.join("runners/df-vortex/Cargo.lock"),
            &format!("{run_s3}/locks/df-vortex.Cargo.lock"),
            &opts.aws_profile,
        )?;
    }
    if required_bins.contains(&"df-parkay") {
        s3_cp_to_s3(
            &root.join("runners/df-parkay/Cargo.lock"),
            &format!("{run_s3}/locks/df-parkay.Cargo.lock"),
            &opts.aws_profile,
        )?;
    }

    // Phase 0 builder if any binary is missing
    let mut builder_receipt: Option<SpotbenchReceipt> = None;
    if !missing_bins.is_empty() {
        let names: Vec<&str> = missing_bins.iter().map(|(n, _)| *n).collect();
        log_status(&format!(
            "[phase-0] launching 1 builder instance (profile={}) for missing binaries: {}",
            opts.builder_profile,
            names.join(", ")
        ));
        let build_out = out_dir.join("shards").join("phase0-builder");
        fs::create_dir_all(&build_out)?;
        let receipt_path = build_out.join("spotbench-receipt.json");
        let log_path = out_dir.join("logs").join("phase0-builder.log");
        let remote_cmd = vec![
            "bash".to_string(),
            "experiments/run-all.sh".to_string(),
            datasets[0].clone(),
            opts.sweep_id.clone(),
        ];
        let args = build_spotbench_args(
            &opts.builder_profile,
            None,
            &opts.aws_profile,
            opts.region.as_deref(),
            opts.ttl,
            &build_out,
            &receipt_path,
            &[
                ("BUILD_ONLY", "1"),
                ("WORKER_MODE", "1"),
                ("EXPERIMENTS_CSV", experiments_csv.as_str()),
            ],
            &remote_cmd,
        );
        let ok = run_spotbench_logged(root, &args, &opts.aws_profile, &log_path)?;
        let rec = read_receipt(&receipt_path);
        if let Some(ref r) = rec {
            ensure_terminated(r, &opts.aws_profile);
        }
        builder_receipt = rec;
        if !ok {
            bail!(
                "Phase 0 binary build failed; see {}",
                log_path.display()
            );
        }
        log_status("[phase-0] builder finished and uploaded binaries to S3.");
    }

    // Phase 1: Fan out shards in parallel
    let expected_keys = expected_result_keys(root, &experiments)?;
    let queue: Mutex<VecDeque<Shard>> = Mutex::new(shards.iter().cloned().collect());
    let outcomes: Mutex<Vec<WorkerOutcome>> = Mutex::new(Vec::new());
    let worker_count = opts.max_parallel.max(1).min(shards.len());

    log_status(&format!(
        "[phase-1] launching {} shard(s) with concurrency={worker_count}",
        shards.len()
    ));

    std::thread::scope(|scope| {
        for _ in 0..worker_count {
            scope.spawn(|| {
                loop {
                    let shard = {
                        let mut q = queue.lock().unwrap();
                        q.pop_front()
                    };
                    let Some(shard) = shard else {
                        break;
                    };

                    if !opts.force
                        && !opts.prepare_only
                        && shard_is_complete_in_s3(
                            &bucket,
                            &opts.sweep_id,
                            &shard,
                            &expected_keys,
                            &opts.aws_profile,
                        )
                    {
                        log_status(&format!(
                            "[phase-1] [{}] all variants already checkpointed in S3 — skipping",
                            shard.name
                        ));
                        outcomes.lock().unwrap().push(WorkerOutcome {
                            shard: shard.name,
                            datasets: shard.datasets,
                            skipped: true,
                            attempts: 0,
                            success: true,
                            wall_secs: 0.0,
                            receipt: None,
                            error: None,
                        });
                        continue;
                    }

                    let shard_t0 = Instant::now();
                    let ds_csv = shard.datasets.join(",");
                    let max_attempts = opts.retries + 1;
                    let mut attempts = 0usize;
                    let mut success = false;
                    let mut last_receipt = None;
                    let mut last_err = None;

                    while attempts < max_attempts {
                        attempts += 1;
                        let attempt_dir = if attempts == 1 {
                            out_dir.join("shards").join(&shard.name)
                        } else {
                            out_dir
                                .join("shards")
                                .join(format!("{}-retry{}", shard.name, attempts - 1))
                        };
                        let _ = fs::create_dir_all(&attempt_dir);
                        let receipt_path = attempt_dir.join("spotbench-receipt.json");
                        let log_path = out_dir.join("logs").join(if attempts == 1 {
                            format!("{}.log", shard.name)
                        } else {
                            format!("{}-retry{}.log", shard.name, attempts - 1)
                        });

                        let mut envs = vec![
                            ("WORKER_MODE", "1"),
                            ("EXPERIMENTS_CSV", experiments_csv.as_str()),
                        ];
                        if opts.prepare_only {
                            envs.push(("PREPARE_ONLY", "1"));
                        }
                        let remote_cmd = vec![
                            "bash".to_string(),
                            "experiments/run-all.sh".to_string(),
                            ds_csv.clone(),
                            opts.sweep_id.clone(),
                        ];
                        let args = build_spotbench_args(
                            &opts.profile,
                            pinned_instance.as_deref(),
                            &opts.aws_profile,
                            opts.region.as_deref(),
                            opts.ttl,
                            &attempt_dir,
                            &receipt_path,
                            &envs,
                            &remote_cmd,
                        );

                        log_status(&format!(
                            "[phase-1] [{}] starting (attempt {attempts}/{max_attempts}, datasets={ds_csv}, log={})",
                            shard.name,
                            log_path.display()
                        ));

                        match run_spotbench_logged(root, &args, &opts.aws_profile, &log_path) {
                            Ok(ok) => {
                                let rec = read_receipt(&receipt_path);
                                if let Some(ref r) = rec {
                                    ensure_terminated(r, &opts.aws_profile);
                                }
                                last_receipt = rec;
                                if ok {
                                    success = true;
                                    last_err = None;
                                    break;
                                }
                                last_err = Some(format!(
                                    "spotbench exited non-zero (see {})",
                                    log_path.display()
                                ));
                                log_status(&format!(
                                    "[phase-1] [{}] failed on attempt {attempts}/{max_attempts} (log={})",
                                    shard.name,
                                    log_path.display()
                                ));
                            }
                            Err(e) => {
                                last_err = Some(e.to_string());
                                log_status(&format!(
                                    "[phase-1] [{}] error on attempt {attempts}/{max_attempts}: {e}",
                                    shard.name
                                ));
                            }
                        }
                    }

                    let wall_secs = shard_t0.elapsed().as_secs_f64();
                    let cost_str = last_receipt
                        .as_ref()
                        .and_then(|r| r.estimated_cost_usd)
                        .map(|c| format!("${c:.4}"))
                        .unwrap_or_else(|| "n/a".to_string());
                    let status_lbl = if success { "DONE" } else { "FAILED" };
                    log_status(&format!(
                        "[phase-1] [{}] {status_lbl} in {} (cost={cost_str})",
                        shard.name,
                        fmt_duration(wall_secs)
                    ));

                    outcomes.lock().unwrap().push(WorkerOutcome {
                        shard: shard.name,
                        datasets: shard.datasets,
                        skipped: false,
                        attempts,
                        success,
                        wall_secs,
                        receipt: last_receipt,
                        error: last_err,
                    });
                }
            });
        }
    });

    let mut outcomes = outcomes.into_inner().unwrap();
    outcomes.sort_by(|a, b| a.shard.cmp(&b.shard));
    let failed_shards: Vec<&WorkerOutcome> = outcomes.iter().filter(|o| !o.success).collect();

    // Phase 2: Local Reduce & Report
    let results_dir = out_dir.join("results");
    if !opts.prepare_only && failed_shards.is_empty() {
        log_status(&format!(
            "[phase-2] syncing {run_s3}/results -> {}",
            results_dir.display()
        ));
        fs::create_dir_all(&results_dir)?;
        s3_sync(
            &format!("{run_s3}/results"),
            &results_dir.to_string_lossy(),
            &opts.aws_profile,
        )?;

        let ds_csv = datasets.join(",");
        for exp_name in &experiments {
            exp::cmd_report(root, exp_name, Some(&ds_csv), None, Some(&results_dir))?;
        }

        let exp_out = results_dir.join("experiments");
        if exp_out.exists() {
            log_status(&format!(
                "[phase-2] uploading unified reports -> {run_s3}/results/experiments"
            ));
            s3_sync(
                &exp_out.to_string_lossy(),
                &format!("{run_s3}/results/experiments"),
                &opts.aws_profile,
            )?;
        }
    }

    // Print combined summary & write sweep-summary.json
    let total_wall = sweep_start.elapsed().as_secs_f64();
    let mut total_cost = builder_receipt
        .as_ref()
        .and_then(|r| r.estimated_cost_usd)
        .unwrap_or(0.0);
    let mut all_terminated = builder_receipt
        .as_ref()
        .and_then(|r| r.terminated)
        .unwrap_or(true);

    println!("\n=== Parallel Sweep Summary: {} ===", opts.sweep_id);
    println!(
        "{:<26} {:<14} {:<12} {:>9} {:>9} {:>10}",
        "Shard", "Instance", "AZ", "Duration", "Cost", "Terminated"
    );
    println!("{}", "-".repeat(86));
    if let Some(ref b) = builder_receipt {
        println!(
            "{:<26} {:<14} {:<12} {:>9} {:>9} {:>10}",
            "phase0-builder",
            b.instance_type.as_deref().unwrap_or("-"),
            b.availability_zone.as_deref().unwrap_or("-"),
            b.duration_seconds
                .map(|s| fmt_duration(s as f64))
                .unwrap_or_else(|| "-".into()),
            b.estimated_cost_usd
                .map(|c| format!("${c:.4}"))
                .unwrap_or_else(|| "-".into()),
            b.terminated
                .map(|t| t.to_string())
                .unwrap_or_else(|| "-".into()),
        );
    }
    for o in &outcomes {
        if o.skipped {
            println!(
                "{:<26} {:<14} {:<12} {:>9} {:>9} {:>10}",
                o.shard, "skipped(s3)", "-", "0.0s", "$0.0000", "n/a"
            );
            continue;
        }
        let rec = o.receipt.as_ref();
        if let Some(c) = rec.and_then(|r| r.estimated_cost_usd) {
            total_cost += c;
        }
        if rec.and_then(|r| r.terminated) == Some(false) {
            all_terminated = false;
        }
        println!(
            "{:<26} {:<14} {:<12} {:>9} {:>9} {:>10}",
            o.shard,
            rec.and_then(|r| r.instance_type.as_deref()).unwrap_or("-"),
            rec.and_then(|r| r.availability_zone.as_deref())
                .unwrap_or("-"),
            fmt_duration(o.wall_secs),
            rec.and_then(|r| r.estimated_cost_usd)
                .map(|c| format!("${c:.4}"))
                .unwrap_or_else(|| "-".into()),
            rec.and_then(|r| r.terminated)
                .map(|t| t.to_string())
                .unwrap_or_else(|| "-".into()),
        );
    }
    println!("{}", "-".repeat(86));
    println!(
        "Total wall time: {} | Total Spot cost: ${total_cost:.4} | All terminated: {all_terminated}",
        fmt_duration(total_wall)
    );
    println!("Artifacts: {}", out_dir.display());

    let summary_json = serde_json::json!({
        "sweep_id": opts.sweep_id,
        "datasets": datasets,
        "bucket": bucket,
        "pinned_instance_type": pinned_instance,
        "total_wall_seconds": total_wall,
        "total_estimated_cost_usd": total_cost,
        "all_terminated": all_terminated,
        "builder": builder_receipt,
        "workers": outcomes,
    });
    fs::write(
        out_dir.join("sweep-summary.json"),
        format!("{}\n", serde_json::to_string_pretty(&summary_json)?),
    )?;

    if !failed_shards.is_empty() {
        let names: Vec<&str> = failed_shards.iter().map(|o| o.shard.as_str()).collect();
        bail!(
            "{} shard(s) failed: {}. Re-run with the same sweep_id '{}' to resume.",
            failed_shards.len(),
            names.join(", "),
            opts.sweep_id
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_sharding_balances_five_datasets_into_three_shards() {
        let ds: Vec<String> = ["tpch", "blockchain", "jsonbench", "clickbench", "searchbench"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let shards = plan_shards(&ds, ShardStrategy::Auto, 4);
        assert_eq!(shards.len(), 3);
        // Every dataset appears exactly once
        let flat: BTreeSet<String> = shards.iter().flat_map(|s| s.datasets.clone()).collect();
        assert_eq!(flat.len(), 5);
        // Max shard estimate should stay <= 15 min
        for s in &shards {
            assert!(
                s.est_minutes <= 15.0,
                "shard {} exceeded 15m: {}",
                s.name,
                s.est_minutes
            );
        }
    }

    #[test]
    fn per_dataset_sharding_creates_one_shard_each() {
        let ds: Vec<String> = ["tpch", "clickbench"].iter().map(|s| s.to_string()).collect();
        let shards = plan_shards(&ds, ShardStrategy::PerDataset, 4);
        assert_eq!(shards.len(), 2);
        assert_eq!(shards[0].datasets, vec!["tpch"]);
        assert_eq!(shards[1].datasets, vec!["clickbench"]);
    }
}
