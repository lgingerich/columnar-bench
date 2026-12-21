mod charts;
mod exp;
mod sweep;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use bench_common::Suite;
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand, ValueEnum};

const VORTEX_FORMATS: &[&str] = &["vortex", "vortex-frse"];
const TPCH_TABLES: &[&str] = &[
    "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier",
];
const CLICKBENCH_URL: &str = "https://datasets.clickhouse.com/hits_compatible/hits.parquet";
const SEARCHBENCH_URL: &str =
    "https://public-pme.s3.eu-west-3.amazonaws.com/text_bench/part_000.parquet";

static LOG_LOCK: Mutex<()> = Mutex::new(());

#[derive(Copy, Clone, Debug, ValueEnum)]
pub enum Profile {
    Release,
    Profiling,
    Debug,
}

impl Profile {
    pub fn as_str(self) -> &'static str {
        match self {
            Profile::Release => "release",
            Profile::Profiling => "profiling",
            Profile::Debug => "debug",
        }
    }

    fn cargo_flags(self) -> &'static [&'static str] {
        match self {
            Profile::Release => &["--release"],
            Profile::Profiling => &["--profile", "profiling"],
            Profile::Debug => &[],
        }
    }
}

#[derive(Parser)]
#[command(
    name = "columnar-bench",
    about = "DataFusion columnar format benchmark harness"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Build required runners and convert any missing datasets for an experiment
    Prepare {
        /// Experiment name (see `--help` for available experiments)
        experiment: String,
        /// Comma-separated suites or dataset tags (e.g. tpch,clickbench)
        #[arg(long)]
        datasets: Option<String>,
        /// Override row count for row-capped suites (e.g. jsonbench, searchbench)
        #[arg(long)]
        rows: Option<u64>,
        /// Comma-separated variant IDs or formats
        #[arg(long)]
        variants: Option<String>,
        /// Parallel format conversions (default: min(formats, cpu_count); use 1 for sequential)
        #[arg(short = 'j', long)]
        jobs: Option<usize>,
        /// Reconvert existing format datasets
        #[arg(long)]
        force: bool,
        #[arg(long, value_enum, default_value_t = Profile::Release)]
        profile: Profile,
    },
    /// Run benchmark queries for an experiment (reuses existing results unless --force) and export tables
    Run {
        /// Experiment name (see `--help` for available experiments)
        experiment: String,
        /// Comma-separated suites or dataset tags (e.g. tpch,clickbench)
        #[arg(long)]
        datasets: Option<String>,
        /// Override row count for row-capped suites (e.g. jsonbench, searchbench)
        #[arg(long)]
        rows: Option<u64>,
        /// Comma-separated variant IDs or formats
        #[arg(long)]
        variants: Option<String>,
        /// Comma-separated query IDs (e.g. 1,6,14)
        #[arg(long)]
        queries: Option<String>,
        #[arg(long)]
        warmup: Option<usize>,
        #[arg(long)]
        iterations: Option<usize>,
        #[arg(long)]
        partitions: Option<usize>,
        /// Re-run even if canonical result JSON already exists
        #[arg(long)]
        force: bool,
        /// Skip generating summary tables/charts (used by parallel worker shards)
        #[arg(long)]
        no_report: bool,
        #[arg(long, value_enum, default_value_t = Profile::Release)]
        profile: Profile,
    },
    /// Print comparison tables and export Markdown/CSV from saved results
    Report {
        /// Experiment name (see `--help` for available experiments)
        experiment: String,
        /// Comma-separated suites or dataset tags (e.g. tpch,clickbench)
        #[arg(long)]
        datasets: Option<String>,
        /// Override row count for row-capped suites (e.g. jsonbench, searchbench)
        #[arg(long)]
        rows: Option<u64>,
        /// Override results directory (defaults to ./results)
        #[arg(long)]
        results_dir: Option<PathBuf>,
    },
    /// Run a parallel S3-backed AWS sweep across sharded Spot instances
    Sweep {
        /// Unique sweep ID (re-running with the same ID resumes from S3 checkpoints)
        sweep_id: String,
        /// Comma-separated datasets to run
        #[arg(long, default_value = "tpch,blockchain,jsonbench,clickbench,searchbench")]
        datasets: String,
        /// Comma-separated experiments to run (defaults to core-formats,parquet-string-encodings,pushdown-ablation,parquet-readers)
        #[arg(long)]
        experiments: Option<String>,
        /// Sharding strategy across Spot workers
        #[arg(long, value_enum, default_value_t = sweep::ShardStrategy::Auto)]
        strategy: sweep::ShardStrategy,
        /// Maximum concurrent Spot worker instances
        #[arg(long, default_value_t = 4)]
        max_parallel: usize,
        /// Spotbench profile for benchmark workers
        #[arg(long, default_value = "mem")]
        profile: String,
        /// Pin an exact EC2 instance type across all workers for apples-to-apples comparisons
        #[arg(long)]
        instance_type: Option<String>,
        /// Spotbench profile for Phase 0 binary builds (only launched if binaries are missing in S3)
        #[arg(long, default_value = "large")]
        builder_profile: String,
        /// AWS CLI / spotbench profile name (defaults to $AWS_PROFILE or "spotbench")
        #[arg(long)]
        aws_profile: Option<String>,
        /// S3 cache bucket override
        #[arg(long)]
        bucket: Option<String>,
        /// AWS region override
        #[arg(long)]
        region: Option<String>,
        /// Hard instance TTL per worker in minutes
        #[arg(long, default_value_t = 90)]
        ttl: u32,
        /// Automatic retries per failed/reclaimed shard
        #[arg(long, default_value_t = 1)]
        retries: usize,
        /// Local output directory (defaults to ./spotbench-results/<sweep_id>)
        #[arg(long)]
        out: Option<PathBuf>,
        /// Only build binaries and prepare/cache datasets in S3
        #[arg(long)]
        prepare_only: bool,
        /// Launch shards even if all expected result JSONs already exist in S3
        #[arg(long)]
        force: bool,
        /// Print shard plan, S3 binary cache status, and spotbench commands without launching instances
        #[arg(long)]
        dry_run: bool,
    },
}

pub struct PrepareOpts {
    pub suite: Suite,
    pub sf: String,
    pub rows: u64,
    pub formats: Vec<String>,
    pub source: Option<PathBuf>,
    pub jobs: Option<usize>,
    pub force: bool,
    pub profile: Profile,
}

pub struct RunOneOpts {
    pub suite: Suite,
    pub sf: String,
    pub rows: u64,
    pub format: String,
    pub runner: Option<String>,
    pub out_json: PathBuf,
    pub warmup: usize,
    pub iterations: usize,
    pub partitions: Option<usize>,
    pub encoded_pushdown: Option<bool>,
    pub queries: Option<String>,
    pub profile: Profile,
}

pub fn log_status(msg: &str) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let rem = secs % 86_400;
    let h = rem / 3600;
    let m = (rem % 3600) / 60;
    let s = rem % 60;
    let _g = LOG_LOCK.lock().unwrap();
    eprintln!("[{h:02}:{m:02}:{s:02}] {msg}");
}

pub fn fmt_duration(seconds: f64) -> String {
    let s = seconds as u64;
    if s < 60 {
        return format!("{seconds:.1}s");
    }
    let (m, rem) = (s / 60, s % 60);
    if m < 60 {
        return format!("{m}m{rem:02}s");
    }
    let (h, m) = (m / 60, m % 60);
    format!("{h}h{m:02}m{rem:02}s")
}

pub fn fmt_bytes(n: u64) -> String {
    let mut val = n as f64;
    for unit in ["B", "KiB", "MiB", "GiB"] {
        if val < 1024.0 || unit == "GiB" {
            return if unit == "B" {
                format!("{n} B")
            } else {
                format!("{val:.2} {unit}")
            };
        }
        val /= 1024.0;
    }
    format!("{val:.2} GiB")
}

fn dir_size_bytes_quiet(path: &Path) -> u64 {
    if !path.exists() {
        return 0;
    }
    if path.is_file() {
        return fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    }
    let mut total = 0u64;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            total += dir_size_bytes_quiet(&entry.path());
        }
    }
    total
}

pub fn dataset_tag(suite: Suite, sf: &str, rows: Option<u64>) -> String {
    match suite {
        Suite::Tpch => format!("tpch-sf{sf}"),
        Suite::Searchbench => {
            let n = rows.unwrap_or(30_000_000);
            if n % 1_000_000 == 0 {
                format!("searchbench-{}m", n / 1_000_000)
            } else {
                format!("searchbench-{n}")
            }
        }
        Suite::Blockchain => "blockchain".to_string(),
        Suite::Clickbench => "clickbench".to_string(),
        Suite::Jsonbench => {
            let n = rows.unwrap_or(10_000_000);
            if n % 1_000_000 == 0 {
                format!("jsonbench-{}m", n / 1_000_000)
            } else if n % 1_000 == 0 {
                format!("jsonbench-{}k", n / 1_000)
            } else {
                format!("jsonbench-{n}")
            }
        }
    }
}

fn suite_dir_name(suite: Suite) -> &'static str {
    match suite {
        Suite::Tpch => "tpch",
        Suite::Clickbench => "clickbench",
        Suite::Searchbench => "searchbench",
        Suite::Blockchain => "blockchain",
        Suite::Jsonbench => "jsonbench",
    }
}

fn runner_spec_by_name(root: &Path, name: &str) -> Result<(&'static str, PathBuf)> {
    match name {
        "df-parquet" => Ok(("df-parquet", root.join("runners/df-parquet"))),
        "df-parkay" => Ok(("df-parkay", root.join("runners/df-parkay"))),
        "df-vortex" => Ok(("df-vortex", root.join("runners/df-vortex"))),
        "df-lance" => Ok(("df-lance", root.join("runners/df-lance"))),
        other => bail!(
            "Unknown runner '{other}' (expected one of: df-parquet, df-parkay, df-vortex, df-lance)"
        ),
    }
}

fn runner_spec(
    root: &Path,
    fmt: &str,
    runner_override: Option<&str>,
) -> Result<(&'static str, PathBuf)> {
    if let Some(name) = runner_override {
        return runner_spec_by_name(root, name);
    }
    if fmt == "lance" {
        Ok(("df-lance", root.join("runners/df-lance")))
    } else if VORTEX_FORMATS.contains(&fmt) {
        Ok(("df-vortex", root.join("runners/df-vortex")))
    } else {
        Ok(("df-parquet", root.join("runners/df-parquet")))
    }
}

fn ensure_runner_bin(
    root: &Path,
    fmt: &str,
    runner_override: Option<&str>,
    profile: Profile,
) -> Result<PathBuf> {
    let (name, dir) = runner_spec(root, fmt, runner_override)?;
    let target_root = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| dir.join("target"));
    let bin = target_root.join(profile.as_str()).join(name);
    if !bin.exists() {
        bail!(
            "Runner binary not found: {}. Run `columnar-bench prepare <experiment>` first.",
            bin.display()
        );
    }
    Ok(bin)
}

fn run_cmd(
    program: &str,
    args: &[String],
    cwd: Option<&Path>,
    label: Option<&str>,
    watch_dir: Option<&Path>,
    heartbeat_secs: f64,
) -> Result<f64> {
    log_status(&format!("+ {program} {}", args.join(" ")));
    let t0 = Instant::now();
    let mut cmd = Command::new(program);
    cmd.args(args);
    if let Some(d) = cwd {
        cmd.current_dir(d);
    }

    let Some(lbl) = label else {
        let status = cmd
            .status()
            .with_context(|| format!("spawning {program}"))?;
        if !status.success() {
            bail!("{program} exited with status {status}");
        }
        return Ok(t0.elapsed().as_secs_f64());
    };

    let mut child = cmd
        .spawn()
        .with_context(|| format!("spawning {program}"))?;
    let mut next_beat = t0 + Duration::from_secs_f64(heartbeat_secs);
    loop {
        if let Some(status) = child.try_wait()? {
            let elapsed = t0.elapsed().as_secs_f64();
            if !status.success() {
                bail!("{lbl} failed with status {status}");
            }
            if let Some(wd) = watch_dir {
                let sz = dir_size_bytes_quiet(wd);
                log_status(&format!(
                    "[done] {lbl} finished in {} ({})",
                    fmt_duration(elapsed),
                    fmt_bytes(sz)
                ));
            } else {
                log_status(&format!(
                    "[done] {lbl} finished in {}",
                    fmt_duration(elapsed)
                ));
            }
            return Ok(elapsed);
        }
        let now = Instant::now();
        if now >= next_beat {
            let elapsed = t0.elapsed().as_secs_f64();
            if let Some(wd) = watch_dir {
                let sz = dir_size_bytes_quiet(wd);
                log_status(&format!(
                    "[progress] {lbl} still running (elapsed {}, output {})",
                    fmt_duration(elapsed),
                    fmt_bytes(sz)
                ));
            } else {
                log_status(&format!(
                    "[progress] {lbl} still running (elapsed {})",
                    fmt_duration(elapsed)
                ));
            }
            next_beat = now + Duration::from_secs_f64(heartbeat_secs);
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

pub fn build_runners(
    root: &Path,
    formats: &[String],
    extra_runners: &[String],
    profile: Profile,
) -> Result<()> {
    let mut targets: Vec<(&'static str, PathBuf)> = Vec::new();
    for f in formats {
        let spec = runner_spec(root, f, None)?;
        if !targets.iter().any(|(n, _)| *n == spec.0) {
            targets.push(spec);
        }
    }
    for r in extra_runners {
        let spec = runner_spec_by_name(root, r)?;
        if !targets.iter().any(|(n, _)| *n == spec.0) {
            targets.push(spec);
        }
    }

    let t_all = Instant::now();
    let skip_existing = std::env::var("SPOTBENCH_PREBUILT_BINS")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    for (idx, (name, cwd)) in targets.iter().enumerate() {
        let target_root = std::env::var_os("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| cwd.join("target"));
        let bin = target_root.join(profile.as_str()).join(name);
        if skip_existing && bin.exists() {
            log_status(&format!(
                "=== [{}/{}] Using prebuilt {name} ({}) ===",
                idx + 1,
                targets.len(),
                bin.display()
            ));
            continue;
        }
        log_status(&format!(
            "=== [{}/{}] Building {name} ({}) ===",
            idx + 1,
            targets.len(),
            profile.as_str()
        ));
        let mut args = vec!["build".to_string()];
        args.extend(profile.cargo_flags().iter().map(|s| (*s).to_string()));
        run_cmd(
            "cargo",
            &args,
            Some(cwd),
            Some(&format!("build {name}")),
            None,
            30.0,
        )?;
    }
    log_status(&format!(
        "=== Build complete ({} runner(s) in {}) ===",
        targets.len(),
        fmt_duration(t_all.elapsed().as_secs_f64())
    ));
    Ok(())
}

fn ensure_fetch_bin(root: &Path) -> Result<PathBuf> {
    let fetch_dir = root.join("runners/df-fetch");
    let target_root = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| fetch_dir.join("target"));
    let bin = target_root.join("release/df-fetch");
    if !bin.exists() {
        log_status("=== Building df-fetch (release) ===");
        run_cmd(
            "cargo",
            &["build".into(), "--release".into()],
            Some(&fetch_dir),
            Some("build df-fetch"),
            None,
            30.0,
        )?;
    }
    Ok(bin)
}

fn prepare_raw_source(root: &Path, opts: &PrepareOpts, raw_dir: &Path) -> Result<(PathBuf, bool)> {
    let binary_as_string = opts.suite == Suite::Clickbench;
    if let Some(src) = &opts.source {
        let abs = fs::canonicalize(src).with_context(|| format!("resolving {}", src.display()))?;
        return Ok((abs, binary_as_string));
    }

    match opts.suite {
        Suite::Tpch => {
            let all_exist = TPCH_TABLES
                .iter()
                .all(|t| raw_dir.join(format!("{t}.parquet")).exists());
            if !all_exist || opts.force {
                let args = vec![
                    "--scale-factor".to_string(),
                    opts.sf.clone(),
                    "--format".to_string(),
                    "parquet".to_string(),
                    "--output-dir".to_string(),
                    raw_dir.to_string_lossy().to_string(),
                ];
                run_cmd("tpchgen-cli", &args, None, None, None, 15.0)
                    .context("running tpchgen-cli (install via: cargo install tpchgen-cli)")?;
            }
            Ok((raw_dir.to_path_buf(), binary_as_string))
        }
        Suite::Searchbench => {
            let hits = raw_dir.join("hits.parquet");
            if !hits.exists() || opts.force {
                let bin = ensure_fetch_bin(root)?;
                let args = vec![
                    "slice-parquet".into(),
                    SEARCHBENCH_URL.into(),
                    "--rows".into(),
                    opts.rows.to_string(),
                    "--out".into(),
                    hits.to_string_lossy().into(),
                ];
                run_cmd(
                    &bin.to_string_lossy(),
                    &args,
                    None,
                    Some("slice searchbench"),
                    None,
                    15.0,
                )?;
            }
            Ok((hits, binary_as_string))
        }
        Suite::Blockchain => {
            let all_exist = ["blocks", "transactions", "logs"]
                .iter()
                .all(|t| raw_dir.join(format!("{t}.parquet")).exists());
            if !all_exist || opts.force {
                let bin = ensure_fetch_bin(root)?;
                let mut args = vec![
                    "fetch-blockchain".into(),
                    "--out-dir".into(),
                    raw_dir.to_string_lossy().into(),
                ];
                if opts.force {
                    args.push("--force".into());
                }
                run_cmd(
                    &bin.to_string_lossy(),
                    &args,
                    None,
                    Some("fetch blockchain"),
                    None,
                    15.0,
                )?;
            }
            Ok((raw_dir.to_path_buf(), binary_as_string))
        }
        Suite::Clickbench => {
            let hits = raw_dir.join("hits.parquet");
            if !hits.exists() || opts.force {
                eprintln!(
                    "Downloading ClickBench hits.parquet (~14 GB) to {}...",
                    hits.display()
                );
                let tmp = raw_dir.join("hits.parquet.tmp");
                let args = vec![
                    "-fL".into(),
                    "-o".into(),
                    tmp.to_string_lossy().into(),
                    CLICKBENCH_URL.into(),
                ];
                if let Err(e) =
                    run_cmd("curl", &args, None, Some("download clickbench"), None, 15.0)
                {
                    let _ = fs::remove_file(&tmp);
                    return Err(e);
                }
                fs::rename(&tmp, &hits)?;
            }
            Ok((hits, binary_as_string))
        }
        Suite::Jsonbench => {
            let bluesky = raw_dir.join("bluesky.parquet");
            if !bluesky.exists() || opts.force {
                let bin = ensure_fetch_bin(root)?;
                let mut args = vec![
                    "fetch-jsonbench".into(),
                    "--rows".into(),
                    opts.rows.to_string(),
                    "--out".into(),
                    bluesky.to_string_lossy().into(),
                ];
                if opts.force {
                    args.push("--force".into());
                }
                run_cmd(
                    &bin.to_string_lossy(),
                    &args,
                    None,
                    Some("fetch jsonbench"),
                    None,
                    15.0,
                )?;
            }
            Ok((bluesky, binary_as_string))
        }
    }
}

pub fn prepare_dataset(root: &Path, opts: &PrepareOpts) -> Result<()> {
    let tag = dataset_tag(opts.suite, &opts.sf, Some(opts.rows));
    let base = root.join("data").join(&tag);
    let raw_dir = base.join("raw");
    fs::create_dir_all(&raw_dir)?;

    let (src_path, binary_as_string) = prepare_raw_source(root, opts, &raw_dir)?;
    let t_all = Instant::now();

    struct PrepTask {
        idx: usize,
        total: usize,
        fmt: String,
        bin: PathBuf,
        args: Vec<String>,
        out_dir: PathBuf,
        report_file: PathBuf,
    }

    let mut tasks = Vec::new();
    for (i, fmt) in opts.formats.iter().enumerate() {
        let out_dir = base.join(fmt);
        let report_file = base.join(format!("convert-{fmt}.json"));
        if out_dir.exists() && report_file.exists() && !opts.force {
            log_status(&format!(
                "[{}/{}] [skip] {} already exists (use --force to reconvert)",
                i + 1,
                opts.formats.len(),
                out_dir.display()
            ));
            continue;
        }
        let bin = ensure_runner_bin(root, fmt, None, opts.profile)?;
        if out_dir.exists() {
            fs::remove_dir_all(&out_dir)?;
        }
        let _ = fs::remove_file(&report_file);

        let mut args = vec![
            "convert".into(),
            "--input".into(),
            src_path.to_string_lossy().into(),
            "--output".into(),
            out_dir.to_string_lossy().into(),
            "--report".into(),
            report_file.to_string_lossy().into(),
        ];
        if fmt != "lance" {
            args.push("--format".into());
            args.push(fmt.clone());
        }
        if binary_as_string {
            args.push("--binary-as-string".into());
        }
        tasks.push(PrepTask {
            idx: i + 1,
            total: opts.formats.len(),
            fmt: fmt.clone(),
            bin,
            args,
            out_dir,
            report_file,
        });
    }

    let run_one = |t: &PrepTask| -> Result<()> {
        log_status(&format!(
            "=== [{}/{}] Preparing {tag} / {} ===",
            t.idx, t.total, t.fmt
        ));
        let res = run_cmd(
            &t.bin.to_string_lossy(),
            &t.args,
            None,
            Some(&format!("prepare {tag}/{}", t.fmt)),
            Some(&t.out_dir),
            15.0,
        );
        if res.is_err() {
            let _ = fs::remove_dir_all(&t.out_dir);
            let _ = fs::remove_file(&t.report_file);
        }
        res.map(|_| ())
    };

    if !tasks.is_empty() {
        let cpus = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        let max_workers = opts.jobs.filter(|&j| j > 0).unwrap_or(cpus).min(tasks.len());
        if max_workers == 1 {
            for t in &tasks {
                run_one(t)?;
            }
        } else {
            log_status(&format!(
                "=== Preparing {} format(s) for {tag} in parallel (jobs={max_workers}) ===",
                tasks.len()
            ));
            let queue = Mutex::new(tasks.iter().collect::<Vec<_>>());
            let errors: Mutex<Vec<String>> = Mutex::new(Vec::new());
            std::thread::scope(|s| {
                for _ in 0..max_workers {
                    s.spawn(|| loop {
                        let next = queue.lock().unwrap().pop();
                        let Some(task) = next else { break };
                        if let Err(e) = run_one(task) {
                            log_status(&format!(
                                "[error] prepare {tag}/{} failed: {e}",
                                task.fmt
                            ));
                            errors.lock().unwrap().push(task.fmt.clone());
                        }
                    });
                }
            });
            let errs = errors.into_inner().unwrap();
            if !errs.is_empty() {
                bail!("Prepare failed for format(s): {}", errs.join(", "));
            }
        }
    }

    log_status(&format!(
        "=== Prepare {tag} complete in {} ===",
        fmt_duration(t_all.elapsed().as_secs_f64())
    ));
    Ok(())
}

pub fn run_one_format(root: &Path, opts: &RunOneOpts) -> Result<()> {
    let tag = dataset_tag(opts.suite, &opts.sf, Some(opts.rows));
    let base = root.join("data").join(&tag);
    let data_dir = base.join(&opts.format);
    let report_file = base.join(format!("convert-{}.json", opts.format));
    if !data_dir.exists() || !report_file.exists() {
        bail!(
            "Prepared data missing or incomplete for {}: {} (expected both data dir and {}). Run `columnar-bench prepare <experiment>` first.",
            opts.format,
            data_dir.display(),
            report_file.file_name().unwrap().to_string_lossy(),
        );
    }
    let bin = ensure_runner_bin(root, &opts.format, opts.runner.as_deref(), opts.profile)?;
    if let Some(parent) = opts.out_json.parent() {
        fs::create_dir_all(parent)?;
    }

    let queries_dir = root.join("queries").join(suite_dir_name(opts.suite));
    let mut args = vec![
        "bench".into(),
        "--suite".into(),
        suite_dir_name(opts.suite).into(),
        "--data-dir".into(),
        data_dir.to_string_lossy().into(),
        "--queries-dir".into(),
        queries_dir.to_string_lossy().into(),
        "--warmup".into(),
        opts.warmup.to_string(),
        "--iterations".into(),
        opts.iterations.to_string(),
        "--output".into(),
        opts.out_json.to_string_lossy().into(),
    ];
    if opts.format != "lance" {
        args.push("--format".into());
        args.push(opts.format.clone());
    }
    if opts.format.starts_with("parquet-")
        && let Some(ep) = opts.encoded_pushdown
    {
        args.push("--encoded-pushdown".into());
        args.push(if ep { "true" } else { "false" }.into());
    }
    if let Some(q) = &opts.queries {
        args.push("--queries".into());
        args.push(q.clone());
    }
    if let Some(p) = opts.partitions {
        args.push("--partitions".into());
        args.push(p.to_string());
    }

    let run_label = match opts.runner.as_deref() {
        Some(r) => format!("bench {tag}/{} ({r})", opts.format),
        None => format!("bench {tag}/{}", opts.format),
    };
    run_cmd(
        &bin.to_string_lossy(),
        &args,
        None,
        Some(&run_label),
        None,
        15.0,
    )?;

    exp::stamp_provenance(
        &opts.out_json,
        root,
        &opts.format,
        opts.profile,
        opts.encoded_pushdown,
        opts.partitions,
        &report_file,
    );

    if let Ok(ckpt_uri) = std::env::var("SPOTBENCH_CHECKPOINT_URI")
        && !ckpt_uri.trim().is_empty()
    {
        let rel = opts
            .out_json
            .strip_prefix(root.join("results"))
            .unwrap_or(&opts.out_json);
        let dst = format!(
            "{}/{}",
            ckpt_uri.trim_end_matches('/'),
            rel.to_string_lossy()
        );
        let status = Command::new("s5cmd")
            .args(["cp", &opts.out_json.to_string_lossy(), &dst])
            .status();
        match status {
            Ok(s) if s.success() => log_status(&format!("[checkpoint] uploaded -> {dst}")),
            Ok(s) => log_status(&format!("[checkpoint] s5cmd exited with {s} (continuing)")),
            Err(e) => log_status(&format!("[checkpoint] s5cmd unavailable ({e}); continuing")),
        }
    }
    Ok(())
}

fn find_repo_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    if manifest_dir.join("runners").exists() {
        return manifest_dir;
    }
    std::env::current_dir().unwrap_or(manifest_dir)
}

fn main() -> Result<()> {
    let root = find_repo_root();
    let after_help = exp::render_experiments_help(&root);
    let matches = Cli::command().after_help(after_help).get_matches();
    let cli = Cli::from_arg_matches(&matches)?;

    match cli.command {
        Commands::Prepare {
            experiment,
            datasets,
            rows,
            variants,
            jobs,
            force,
            profile,
        } => exp::cmd_prepare(
            &root,
            &experiment,
            datasets.as_deref(),
            rows,
            variants.as_deref(),
            force,
            jobs,
            profile,
        ),
        Commands::Run {
            experiment,
            datasets,
            rows,
            variants,
            queries,
            warmup,
            iterations,
            partitions,
            force,
            no_report,
            profile,
        } => exp::cmd_run(
            &root,
            &experiment,
            datasets.as_deref(),
            rows,
            variants.as_deref(),
            queries.as_deref(),
            force,
            no_report,
            warmup,
            iterations,
            partitions,
            profile,
        ),
        Commands::Report {
            experiment,
            datasets,
            rows,
            results_dir,
        } => exp::cmd_report(
            &root,
            &experiment,
            datasets.as_deref(),
            rows,
            results_dir.as_deref(),
        ),
        Commands::Sweep {
            sweep_id,
            datasets,
            experiments,
            strategy,
            max_parallel,
            profile,
            instance_type,
            builder_profile,
            aws_profile,
            bucket,
            region,
            ttl,
            retries,
            out,
            prepare_only,
            force,
            dry_run,
        } => {
            let aws_profile = aws_profile
                .or_else(|| std::env::var("AWS_PROFILE").ok().filter(|s| !s.trim().is_empty()))
                .unwrap_or_else(|| "spotbench".to_string());
            sweep::cmd_sweep(
                &root,
                sweep::SweepOpts {
                    sweep_id,
                    datasets,
                    experiments,
                    strategy,
                    max_parallel,
                    profile,
                    instance_type,
                    builder_profile,
                    aws_profile,
                    bucket,
                    region,
                    ttl,
                    retries,
                    out_dir: out,
                    prepare_only,
                    force,
                    dry_run,
                },
            )
        }
    }
}
