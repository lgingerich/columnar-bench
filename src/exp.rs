use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use bench_common::{BenchReport, ConvertReport, Suite};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::charts::{ChartDataset, ChartQueryPoint, ChartVariantSummary, write_charts};
use crate::{
    PrepareOpts, Profile, RunOneOpts, build_runners, dataset_tag, log_status, prepare_dataset,
    run_one_format,
};

#[derive(Debug, Clone, Deserialize)]
pub struct CatalogSpec {
    #[serde(default)]
    pub defaults: ExperimentDefaults,
    #[serde(default)]
    pub dataset_sets: BTreeMap<String, Vec<DatasetSpec>>,
    #[serde(default)]
    pub variants: BTreeMap<String, CatalogVariantSpec>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CatalogVariantSpec {
    pub format: String,
    pub runner: Option<String>,
    pub label: Option<String>,
    pub encoded_pushdown: Option<bool>,
    pub result_key: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum VariantInclude {
    Id(String),
    Override { id: String, label: Option<String> },
}

#[derive(Debug, Clone, Deserialize)]
struct RawExperimentSpec {
    name: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    description: String,
    baseline: Option<String>,
    #[serde(default)]
    defaults: ExperimentDefaults,
    dataset_set: Option<String>,
    #[serde(default)]
    datasets: Vec<DatasetSpec>,
    #[serde(default)]
    include: Vec<VariantInclude>,
    #[serde(default)]
    variants: Vec<VariantSpec>,
}

#[derive(Debug, Clone)]
pub struct ExperimentSpec {
    pub name: String,
    pub title: String,
    pub description: String,
    pub baseline: Option<String>,
    pub defaults: ExperimentDefaults,
    pub datasets: Vec<DatasetSpec>,
    pub variants: Vec<VariantSpec>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ExperimentDefaults {
    pub warmup: Option<usize>,
    pub iterations: Option<usize>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DatasetSpec {
    pub suite: Suite,
    pub sf: Option<String>,
    pub rows: Option<u64>,
}

impl DatasetSpec {
    pub fn sf_str(&self) -> &str {
        self.sf.as_deref().unwrap_or("1")
    }

    pub fn rows_val(&self) -> u64 {
        match self.suite {
            Suite::Jsonbench => self.rows.unwrap_or(10_000_000),
            _ => self.rows.unwrap_or(30_000_000),
        }
    }

    pub fn tag(&self) -> String {
        dataset_tag(self.suite, self.sf_str(), Some(self.rows_val()))
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct VariantSpec {
    pub id: String,
    pub format: String,
    pub runner: Option<String>,
    pub label: Option<String>,
    pub encoded_pushdown: Option<bool>,
    pub result_key: Option<String>,
}

impl VariantSpec {
    pub fn display_label(&self) -> &str {
        self.label.as_deref().unwrap_or(&self.id)
    }

    pub fn result_key(&self) -> String {
        if let Some(k) = &self.result_key {
            return k.clone();
        }
        if self.runner.is_some() {
            return self.id.clone();
        }
        if self.format.starts_with("parquet-") && self.encoded_pushdown == Some(false) {
            return format!("{}__ep-false", self.format);
        }
        self.format.clone()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachineInfo {
    /// "aws-ec2" or "local"
    pub environment: String,
    pub instance_type: Option<String>,
    pub availability_zone: Option<String>,
    pub region: Option<String>,
    pub instance_id: Option<String>,
    pub os: String,
    pub arch: String,
    pub cpu_model: String,
    pub cpu_cores: usize,
    pub memory_gib: f64,
    pub hostname: String,
    pub summary: String,
}

fn cmd_stdout(program: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(program).args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
}

fn detect_cpu_model() -> String {
    if cfg!(target_os = "macos") {
        if let Some(s) = cmd_stdout("sysctl", &["-n", "machdep.cpu.brand_string"]) {
            return s;
        }
    } else if cfg!(target_os = "linux") {
        if let Some(out) = cmd_stdout("lscpu", &[]) {
            for line in out.lines() {
                if let Some(rest) = line.strip_prefix("Model name:") {
                    let v = rest.trim();
                    if !v.is_empty() && v != "-" {
                        return v.to_string();
                    }
                }
            }
        }
        if let Ok(cpuinfo) = fs::read_to_string("/proc/cpuinfo") {
            for line in cpuinfo.lines() {
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("model name")
                {
                    let v = v.trim();
                    if !v.is_empty() {
                        return v.to_string();
                    }
                }
            }
        }
    }
    std::env::consts::ARCH.to_string()
}

fn detect_memory_gib() -> f64 {
    let bytes: u64 = if cfg!(target_os = "macos") {
        cmd_stdout("sysctl", &["-n", "hw.memsize"])
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0)
    } else if cfg!(target_os = "linux") {
        fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|s| {
                s.lines().find_map(|line| {
                    let rest = line.strip_prefix("MemTotal:")?.trim();
                    let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
                    Some(kb * 1024)
                })
            })
            .unwrap_or(0)
    } else {
        0
    };
    ((bytes as f64 / (1024.0_f64.powi(3))) * 10.0).round() / 10.0
}

fn is_ec2_host() -> bool {
    if std::env::var("SPOTBENCH_INSTANCE_TYPE")
        .ok()
        .is_some_and(|v| !v.trim().is_empty())
    {
        return true;
    }
    for path in [
        "/sys/devices/virtual/dmi/id/sys_vendor",
        "/sys/devices/virtual/dmi/id/board_vendor",
        "/sys/hypervisor/uuid",
    ] {
        if let Ok(s) = fs::read_to_string(path) {
            let lower = s.to_ascii_lowercase();
            if lower.contains("amazon") || lower.starts_with("ec2") {
                return true;
            }
        }
    }
    false
}

pub fn detect_machine_info() -> MachineInfo {
    let os = std::env::consts::OS.to_string();
    let arch = std::env::consts::ARCH.to_string();
    let cpu_model = detect_cpu_model();
    let cpu_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let memory_gib = detect_memory_gib();
    let hostname = cmd_stdout("hostname", &[])
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "unknown".to_string());

    let ec2 = is_ec2_host();
    let environment = if ec2 { "aws-ec2" } else { "local" }.to_string();
    let instance_type = std::env::var("SPOTBENCH_INSTANCE_TYPE")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let availability_zone = std::env::var("SPOTBENCH_AZ")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let region = if ec2 {
        std::env::var("SPOTBENCH_REGION")
            .or_else(|_| std::env::var("AWS_REGION"))
            .ok()
            .filter(|s| !s.trim().is_empty())
    } else {
        None
    };
    let instance_id = std::env::var("SPOTBENCH_INSTANCE_ID")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let summary = if ec2 {
        let itype = instance_type.as_deref().unwrap_or("ec2");
        let loc = availability_zone
            .as_deref()
            .or(region.as_deref())
            .map(|z| format!(" ({z})"))
            .unwrap_or_default();
        format!("aws-ec2 {itype}{loc} — {cpu_model}, {cpu_cores}c, {memory_gib:.1} GiB, {os}/{arch}")
    } else {
        format!("local ({hostname}) — {cpu_model}, {cpu_cores}c, {memory_gib:.1} GiB, {os}/{arch}")
    };

    MachineInfo {
        environment,
        instance_type,
        availability_zone,
        region,
        instance_id,
        os,
        arch,
        cpu_model,
        cpu_cores,
        memory_gib,
        hostname,
        summary,
    }
}

fn extract_machine_summary(raw_json: &str) -> Option<String> {
    let val: Value = serde_json::from_str(raw_json).ok()?;
    let m = val.get("provenance")?.get("machine")?;
    if let Some(s) = m.get("summary").and_then(Value::as_str) {
        return Some(s.to_string());
    }
    let env = m.get("environment").and_then(Value::as_str).unwrap_or("unknown");
    let itype = m.get("instance_type").and_then(Value::as_str);
    Some(match itype {
        Some(t) => format!("{env} {t}"),
        None => env.to_string(),
    })
}

fn extract_machine_instance_type(raw_json: &str) -> Option<String> {
    let val: Value = serde_json::from_str(raw_json).ok()?;
    val.get("provenance")?
        .get("machine")?
        .get("instance_type")?
        .as_str()
        .map(str::to_string)
}

fn extract_convert_stats_from_result(raw_json: &str) -> Option<ConvertStats> {
    let val: Value = serde_json::from_str(raw_json).ok()?;
    let conv = val.get("provenance")?.get("convert")?;
    if conv.is_null() {
        return None;
    }
    serde_json::from_value(conv.clone()).ok()
}

#[derive(Debug, Clone, Serialize)]
struct GitInfo {
    sha: String,
    branch: String,
    dirty: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConvertStats {
    pub input_bytes: u64,
    pub output_bytes: u64,
    pub conversion_secs: f64,
    pub encode_mb_s: Option<f64>,
}

fn utc_timestamp_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}Z")
}

fn git_info(repo_dir: &Path) -> Option<GitInfo> {
    if !repo_dir.exists() {
        return None;
    }
    let run = |args: &[&str]| -> Option<String> {
        let out = Command::new("git")
            .arg("-C")
            .arg(repo_dir)
            .args(args)
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
    };
    let sha = run(&["rev-parse", "--short", "HEAD"])?;
    let branch = run(&["rev-parse", "--abbrev-ref", "HEAD"])?;
    let dirty = !run(&["status", "--porcelain"])?.is_empty();
    Some(GitInfo { sha, branch, dirty })
}

fn extract_cargo_path(cargo_toml: &Path, dep_name: &str) -> Option<PathBuf> {
    let text = fs::read_to_string(cargo_toml).ok()?;
    for line in text.lines() {
        let trimmed = line.trim();
        let Some(rest) = trimmed.strip_prefix(dep_name) else {
            continue;
        };
        let rest = rest.trim_start();
        if !rest.starts_with('=') {
            continue;
        }
        let Some(idx) = rest.find("path") else {
            continue;
        };
        let after_path = rest[idx + 4..].trim_start();
        let after_eq = after_path.strip_prefix('=')?.trim_start();
        let after_q = after_eq.strip_prefix('"')?;
        let end_q = after_q.find('"')?;
        let raw = PathBuf::from(&after_q[..end_q]);
        return Some(if raw.is_absolute() {
            raw
        } else {
            cargo_toml.parent()?.join(raw)
        });
    }
    None
}

fn extract_lockfile_git_infos(lock_path: &Path, repos: &mut BTreeMap<String, GitInfo>) {
    let Ok(text) = fs::read_to_string(lock_path) else {
        return;
    };
    for line in text.lines() {
        let trimmed = line.trim();
        let Some(rest) = trimmed.strip_prefix("source = \"git+") else {
            continue;
        };
        let Some(url) = rest.strip_suffix('"') else {
            continue;
        };
        let Some((base_and_query, full_sha)) = url.rsplit_once('#') else {
            continue;
        };
        let (base_url, query) = base_and_query
            .split_once('?')
            .map_or((base_and_query, ""), |(b, q)| (b, q));
        let repo_name = base_url
            .rsplit('/')
            .next()
            .unwrap_or("")
            .trim_end_matches(".git");
        if repo_name.is_empty() || full_sha.is_empty() {
            continue;
        }
        let branch = query
            .split('&')
            .find_map(|kv| kv.strip_prefix("branch="))
            .unwrap_or("HEAD")
            .to_string();
        let sha = full_sha[..full_sha.len().min(8)].to_string();
        repos.entry(repo_name.to_string()).or_insert(GitInfo {
            sha,
            branch,
            dirty: false,
        });
    }
}

fn discover_repo_git_info(root: &Path) -> BTreeMap<String, GitInfo> {
    let mut repos = BTreeMap::new();
    if let Some(info) = git_info(root) {
        repos.insert("columnar-bench".to_string(), info);
    }
    if let Some(parquet_dep) =
        extract_cargo_path(&root.join("runners/df-parquet/Cargo.toml"), "parquet")
    {
        if let Some(parent) = parquet_dep.parent()
            && let Some(info) = git_info(parent)
        {
            repos.insert("arrow-rs".to_string(), info);
        }
        if let Some(frse_dep) = extract_cargo_path(&parquet_dep.join("Cargo.toml"), "frse")
            && let Some(frse_root) = frse_dep.parent().and_then(Path::parent)
            && let Some(info) = git_info(frse_root)
        {
            repos.insert("frse".to_string(), info);
        }
    }
    if let Some(vortex_dep) =
        extract_cargo_path(&root.join("runners/df-vortex/Cargo.toml"), "vortex")
        && let Some(vortex_root) = vortex_dep.parent()
    {
        if let Some(info) = git_info(vortex_root) {
            repos.insert("vortex".to_string(), info);
        }
        if !repos.contains_key("frse")
            && let Some(frse_dep) = extract_cargo_path(&vortex_root.join("Cargo.toml"), "frse")
            && let Some(frse_root) = frse_dep.parent().and_then(Path::parent)
            && let Some(info) = git_info(frse_root)
        {
            repos.insert("frse".to_string(), info);
        }
    }
    for lock in [
        "runners/df-parquet/Cargo.lock",
        "runners/df-parkay/Cargo.lock",
        "runners/df-vortex/Cargo.lock",
    ] {
        extract_lockfile_git_infos(&root.join(lock), &mut repos);
    }
    repos
}

pub fn load_convert_stats(convert_report: &Path) -> Option<ConvertStats> {
    let text = fs::read_to_string(convert_report).ok()?;
    let rep: ConvertReport = serde_json::from_str(&text).ok()?;
    let encode_mb_s = if rep.conversion_secs > 0.0 {
        let mb_s = (rep.input_bytes as f64 / (1024.0 * 1024.0)) / rep.conversion_secs;
        Some((mb_s * 100.0).round() / 100.0)
    } else {
        None
    };
    Some(ConvertStats {
        input_bytes: rep.input_bytes,
        output_bytes: rep.output_bytes,
        conversion_secs: rep.conversion_secs,
        encode_mb_s,
    })
}

pub fn stamp_provenance(
    out_json: &Path,
    root: &Path,
    fmt: &str,
    profile: Profile,
    encoded_pushdown: Option<bool>,
    partitions: Option<usize>,
    convert_report: &Path,
) {
    let Ok(text) = fs::read_to_string(out_json) else {
        return;
    };
    let Ok(mut payload) = serde_json::from_str::<Value>(&text) else {
        return;
    };
    let eff_pushdown = if fmt.starts_with("parquet-") {
        Some(encoded_pushdown.unwrap_or(true))
    } else {
        None
    };
    let prov = json!({
        "timestamp_utc": utc_timestamp_now(),
        "machine": detect_machine_info(),
        "profile": profile.as_str(),
        "encoded_pushdown": eff_pushdown,
        "partitions": partitions,
        "convert": load_convert_stats(convert_report),
        "git": discover_repo_git_info(root),
    });
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("provenance".to_string(), prov);
        if let Ok(pretty) = serde_json::to_string_pretty(&payload) {
            let _ = fs::write(out_json, format!("{pretty}\n"));
        }
    }
}

pub fn load_catalog(root: &Path) -> Result<Option<CatalogSpec>> {
    let p = root.join("experiments").join("catalog.json");
    if !p.exists() {
        return Ok(None);
    }
    let text = fs::read_to_string(&p).with_context(|| format!("reading {}", p.display()))?;
    let cat: CatalogSpec =
        serde_json::from_str(&text).with_context(|| format!("parsing {}", p.display()))?;
    Ok(Some(cat))
}

fn parse_experiment_file(path: &Path, catalog: Option<&CatalogSpec>) -> Result<ExperimentSpec> {
    let text = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let raw: RawExperimentSpec =
        serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;

    let defaults = ExperimentDefaults {
        warmup: raw
            .defaults
            .warmup
            .or_else(|| catalog.and_then(|c| c.defaults.warmup)),
        iterations: raw
            .defaults
            .iterations
            .or_else(|| catalog.and_then(|c| c.defaults.iterations)),
    };

    let datasets = if !raw.datasets.is_empty() {
        raw.datasets
    } else if let Some(set_name) = &raw.dataset_set {
        let cat = catalog.with_context(|| {
            format!(
                "{} references dataset_set '{set_name}' but experiments/catalog.json is missing",
                path.display()
            )
        })?;
        cat.dataset_sets
            .get(set_name)
            .cloned()
            .with_context(|| {
                format!(
                    "{} references unknown dataset_set '{set_name}' (available: {})",
                    path.display(),
                    cat.dataset_sets.keys().cloned().collect::<Vec<_>>().join(", ")
                )
            })?
    } else {
        bail!(
            "{} must specify either 'dataset_set' or 'datasets'",
            path.display()
        );
    };

    let mut variants = Vec::new();
    if !raw.include.is_empty() {
        let cat = catalog.with_context(|| {
            format!(
                "{} uses 'include' but experiments/catalog.json is missing",
                path.display()
            )
        })?;
        for inc in raw.include {
            let (id, label_override) = match inc {
                VariantInclude::Id(id) => (id, None),
                VariantInclude::Override { id, label } => (id, label),
            };
            let def = cat.variants.get(&id).with_context(|| {
                format!(
                    "{} includes unknown variant '{id}' (available in catalog.json: {})",
                    path.display(),
                    cat.variants.keys().cloned().collect::<Vec<_>>().join(", ")
                )
            })?;
            variants.push(VariantSpec {
                id,
                format: def.format.clone(),
                runner: def.runner.clone(),
                label: label_override.or_else(|| def.label.clone()),
                encoded_pushdown: def.encoded_pushdown,
                result_key: def.result_key.clone(),
            });
        }
    }
    variants.extend(raw.variants);
    if variants.is_empty() {
        bail!(
            "{} must specify at least one variant via 'include' or 'variants'",
            path.display()
        );
    }

    Ok(ExperimentSpec {
        name: raw.name,
        title: raw.title,
        description: raw.description,
        baseline: raw.baseline,
        defaults,
        datasets,
        variants,
    })
}

pub fn list_experiments(root: &Path) -> Result<Vec<ExperimentSpec>> {
    let exp_dir = root.join("experiments");
    if !exp_dir.exists() {
        return Ok(Vec::new());
    }
    let catalog = load_catalog(root)?;
    let mut paths: Vec<PathBuf> = Vec::new();
    for entry in fs::read_dir(&exp_dir)? {
        let p = entry?.path().join("experiment.json");
        if p.exists() {
            paths.push(p);
        }
    }
    paths.sort();
    let mut specs = Vec::with_capacity(paths.len());
    for p in paths {
        specs.push(parse_experiment_file(&p, catalog.as_ref())?);
    }
    Ok(specs)
}

pub fn render_experiments_help(root: &Path) -> String {
    let Ok(exps) = list_experiments(root) else {
        return String::new();
    };
    if exps.is_empty() {
        return String::new();
    }
    let mut out = String::from("Experiments (defined in experiments/catalog.json + experiments/*/experiment.json):\n");
    for e in &exps {
        let ds_list: Vec<String> = e.datasets.iter().map(DatasetSpec::tag).collect();
        let var_list: Vec<&str> = e.variants.iter().map(|v| v.id.as_str()).collect();
        out.push_str(&format!("  {} — {}\n", e.name, e.title));
        out.push_str(&format!("    datasets: {}\n", ds_list.join(", ")));
        out.push_str(&format!("    variants: {}\n", var_list.join(", ")));
    }
    out.push_str("\nExamples:\n");
    out.push_str("  columnar-bench prepare core-formats --datasets tpch,clickbench\n");
    out.push_str("  columnar-bench run pushdown-ablation\n");
    out.push_str("  columnar-bench report core-formats\n");
    out
}

pub fn load_experiment(root: &Path, name: &str) -> Result<ExperimentSpec> {
    let p = root.join("experiments").join(name).join("experiment.json");
    if !p.exists() {
        let avail: Vec<String> = list_experiments(root)?
            .into_iter()
            .map(|e| e.name)
            .collect();
        bail!(
            "Unknown experiment '{name}' (expected {}). Available: {}",
            p.display(),
            if avail.is_empty() {
                "(none)".to_string()
            } else {
                avail.join(", ")
            }
        );
    }
    let catalog = load_catalog(root)?;
    parse_experiment_file(&p, catalog.as_ref())
}

fn filter_datasets(
    spec: &ExperimentSpec,
    raw_filter: Option<&str>,
    rows_override: Option<u64>,
) -> Result<Vec<DatasetSpec>> {
    let apply_override = |d: &DatasetSpec| -> DatasetSpec {
        let mut copy = d.clone();
        if let Some(r) = rows_override
            && matches!(copy.suite, Suite::Searchbench | Suite::Jsonbench)
        {
            copy.rows = Some(r);
        }
        copy
    };
    let Some(raw) = raw_filter else {
        return Ok(spec.datasets.iter().map(apply_override).collect());
    };
    let wanted: BTreeSet<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let selected: Vec<DatasetSpec> = spec
        .datasets
        .iter()
        .filter(|d| {
            let suite_str = suite_name(d.suite);
            let orig_tag = d.tag();
            let ov_tag = apply_override(d).tag();
            wanted.contains(suite_str)
                || wanted.contains(orig_tag.as_str())
                || wanted.contains(ov_tag.as_str())
        })
        .map(apply_override)
        .collect();
    if selected.is_empty() {
        let valid: Vec<String> = spec.datasets.iter().map(DatasetSpec::tag).collect();
        bail!(
            "No datasets matched '{raw}'. Available in experiment: {}",
            valid.join(", ")
        );
    }
    Ok(selected)
}

fn filter_variants<'a>(
    spec: &'a ExperimentSpec,
    raw_filter: Option<&str>,
) -> Result<Vec<&'a VariantSpec>> {
    let Some(raw) = raw_filter else {
        return Ok(spec.variants.iter().collect());
    };
    let wanted: BTreeSet<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let selected: Vec<&VariantSpec> = spec
        .variants
        .iter()
        .filter(|v| wanted.contains(v.id.as_str()) || wanted.contains(v.format.as_str()))
        .collect();
    if selected.is_empty() {
        let valid: Vec<&str> = spec.variants.iter().map(|v| v.id.as_str()).collect();
        bail!(
            "No variants matched '{raw}'. Available in experiment: {}",
            valid.join(", ")
        );
    }
    Ok(selected)
}

fn suite_name(s: Suite) -> &'static str {
    match s {
        Suite::Tpch => "tpch",
        Suite::Clickbench => "clickbench",
        Suite::Searchbench => "searchbench",
        Suite::Blockchain => "blockchain",
        Suite::Jsonbench => "jsonbench",
    }
}

fn resolve_existing_raw(data_dir: &Path, suite: Suite) -> Option<PathBuf> {
    let raw_dir = data_dir.join("raw");
    if matches!(suite, Suite::Clickbench | Suite::Searchbench) {
        let hits = raw_dir.join("hits.parquet");
        return hits.exists().then_some(hits);
    }
    if suite == Suite::Jsonbench {
        let bluesky = raw_dir.join("bluesky.parquet");
        return bluesky.exists().then_some(bluesky);
    }
    if raw_dir.exists()
        && fs::read_dir(&raw_dir).ok()?.any(|e| {
            e.ok()
                .is_some_and(|e| e.path().extension().and_then(|x| x.to_str()) == Some("parquet"))
        })
    {
        return Some(raw_dir);
    }
    None
}

#[allow(clippy::too_many_arguments)]
pub fn cmd_prepare(
    root: &Path,
    name: &str,
    dataset_filter: Option<&str>,
    rows_override: Option<u64>,
    variant_filter: Option<&str>,
    force: bool,
    jobs: Option<usize>,
    profile: Profile,
) -> Result<()> {
    let spec = load_experiment(root, name)?;
    let datasets = filter_datasets(&spec, dataset_filter, rows_override)?;
    let variants = filter_variants(&spec, variant_filter)?;

    let mut formats = Vec::new();
    let mut extra_runners = Vec::new();
    for v in variants {
        if !formats.contains(&v.format) {
            formats.push(v.format.clone());
        }
        if let Some(r) = &v.runner
            && !extra_runners.contains(r)
        {
            extra_runners.push(r.clone());
        }
    }

    // Build required runner binaries first (fast no-op when already up to date).
    build_runners(root, &formats, &extra_runners, profile)?;

    for ds in datasets {
        let tag = ds.tag();
        let existing_raw = resolve_existing_raw(&root.join("data").join(&tag), ds.suite);
        prepare_dataset(
            root,
            &PrepareOpts {
                suite: ds.suite,
                sf: ds.sf_str().to_string(),
                rows: ds.rows_val(),
                formats: formats.clone(),
                source: existing_raw,
                jobs,
                force,
                profile,
            },
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn cmd_run(
    root: &Path,
    name: &str,
    dataset_filter: Option<&str>,
    rows_override: Option<u64>,
    variant_filter: Option<&str>,
    queries: Option<&str>,
    force: bool,
    no_report: bool,
    warmup_override: Option<usize>,
    iterations_override: Option<usize>,
    partitions: Option<usize>,
    profile: Profile,
) -> Result<()> {
    let spec = load_experiment(root, name)?;
    let datasets = filter_datasets(&spec, dataset_filter, rows_override)?;
    let variants = filter_variants(&spec, variant_filter)?;
    let warmup = warmup_override.or(spec.defaults.warmup).unwrap_or(1);
    let iterations = iterations_override.or(spec.defaults.iterations).unwrap_or(3);
    let is_partial = queries.is_some();

    for ds in &datasets {
        let tag = ds.tag();
        let res_dir = if is_partial {
            root.join("results")
                .join("experiments")
                .join(name)
                .join("partial")
                .join(&tag)
        } else {
            root.join("results").join(&tag)
        };
        fs::create_dir_all(&res_dir)?;

        for (idx, v) in variants.iter().enumerate() {
            let rkey = v.result_key();
            let out_json = res_dir.join(format!("{rkey}.json"));
            let rel = out_json.strip_prefix(root).unwrap_or(&out_json);
            if !is_partial && out_json.exists() && !force {
                log_status(&format!(
                    "[{}/{}] [reuse] {tag} / {} -> {} (use --force to re-run)",
                    idx + 1,
                    variants.len(),
                    v.id,
                    rel.display()
                ));
                continue;
            }
            let ep_label = match v.encoded_pushdown {
                Some(true) => "true",
                Some(false) => "false",
                None => "default",
            };
            let runner_label = v.runner.as_deref().unwrap_or("default");
            log_status(&format!(
                "=== [{}/{}] {name}: {tag} / {} (format={}, runner={runner_label}, encoded_pushdown={ep_label}) ===",
                idx + 1,
                variants.len(),
                v.id,
                v.format
            ));
            run_one_format(
                root,
                &RunOneOpts {
                    suite: ds.suite,
                    sf: ds.sf_str().to_string(),
                    rows: ds.rows_val(),
                    format: v.format.clone(),
                    runner: v.runner.clone(),
                    out_json,
                    warmup,
                    iterations,
                    partitions,
                    encoded_pushdown: v.encoded_pushdown,
                    queries: queries.map(str::to_string),
                    profile,
                },
            )?;
        }
    }

    if no_report {
        return Ok(());
    }
    if is_partial {
        let partial_root = root
            .join("results")
            .join("experiments")
            .join(name)
            .join("partial");
        print_and_export_report(root, &spec, &datasets, &partial_root, false)
    } else {
        cmd_report(root, name, dataset_filter, rows_override, None)
    }
}

fn csv_escape(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

fn format_commas_2dp(v: f64) -> String {
    let raw = format!("{v:.2}");
    let (int_part, frac_part) = raw.split_once('.').unwrap_or((&raw, "00"));
    let neg = int_part.starts_with('-');
    let digits = if neg { &int_part[1..] } else { int_part };
    let mut out = String::new();
    for (i, ch) in digits.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    let grouped: String = out.chars().rev().collect();
    if neg {
        format!("-{grouped}.{frac_part}")
    } else {
        format!("{grouped}.{frac_part}")
    }
}

pub fn cmd_report(
    root: &Path,
    name: &str,
    dataset_filter: Option<&str>,
    rows_override: Option<u64>,
    results_dir_override: Option<&Path>,
) -> Result<()> {
    let spec = load_experiment(root, name)?;
    let datasets = filter_datasets(&spec, dataset_filter, rows_override)?;
    let results_root = results_dir_override
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("results"));
    print_and_export_report(root, &spec, &datasets, &results_root, true)
}

fn print_and_export_report(
    root: &Path,
    spec: &ExperimentSpec,
    datasets: &[DatasetSpec],
    results_root: &Path,
    write_exports: bool,
) -> Result<()> {
    let name = &spec.name;
    let baseline_id = spec
        .baseline
        .clone()
        .unwrap_or_else(|| spec.variants[0].id.clone());
    let out_dir = results_root.join("experiments").join(name);
    if write_exports {
        fs::create_dir_all(&out_dir)?;
    }

    let title = if spec.title.is_empty() {
        spec.name.as_str()
    } else {
        spec.title.as_str()
    };

    let mut md_lines = vec![
        format!("# {title}"),
        String::new(),
        spec.description.clone(),
        String::new(),
    ];
    let mut summary_csv = vec![
        "experiment,dataset,variant_id,label,format,machine,data_bytes,size_gib,size_vs_baseline,encode_mb_s,queries_completed,total_ms,geomean_ms,speedup_vs_baseline".to_string(),
    ];
    let mut per_query_csv = vec![
        "experiment,dataset,variant_id,label,format,query,median_ms,min_ms,row_count".to_string(),
    ];
    let mut chart_datasets: Vec<ChartDataset> = Vec::new();

    for ds in datasets {
        let tag = ds.tag();
        let res_dir = results_root.join(&tag);
        let data_dir = root.join("data").join(&tag);

        let mut loaded: BTreeMap<String, BenchReport> = BTreeMap::new();
        let mut machines: BTreeMap<String, String> = BTreeMap::new();
        let mut instance_types: BTreeSet<String> = BTreeSet::new();
        let mut conv: BTreeMap<String, Option<ConvertStats>> = BTreeMap::new();
        for v in &spec.variants {
            let p = res_dir.join(format!("{}.json", v.result_key()));
            let mut embedded_conv = None;
            if p.exists() {
                let text = fs::read_to_string(&p)?;
                if let Some(msum) = extract_machine_summary(&text) {
                    machines.insert(v.id.clone(), msum);
                }
                if let Some(itype) = extract_machine_instance_type(&text) {
                    instance_types.insert(itype);
                }
                embedded_conv = extract_convert_stats_from_result(&text);
                let rep: BenchReport = serde_json::from_str(&text)
                    .with_context(|| format!("parsing {}", p.display()))?;
                loaded.insert(v.id.clone(), rep);
            }
            conv.insert(
                v.id.clone(),
                load_convert_stats(&data_dir.join(format!("convert-{}.json", v.format)))
                    .or(embedded_conv),
            );
        }

        if loaded.is_empty() {
            println!("\n=== {} / {tag}: no results found ===", spec.name);
            continue;
        }

        let present: Vec<&VariantSpec> = spec
            .variants
            .iter()
            .filter(|v| loaded.contains_key(&v.id))
            .collect();
        let base_v_id = if loaded.contains_key(&baseline_id) {
            baseline_id.clone()
        } else {
            present[0].id.clone()
        };

        let mut all_q = BTreeSet::new();
        let mut by_v_q: BTreeMap<String, BTreeMap<usize, &bench_common::QueryReport>> =
            BTreeMap::new();
        for (vid, rep) in &loaded {
            let mut qmap = BTreeMap::new();
            for q in &rep.queries {
                all_q.insert(q.query);
                qmap.insert(q.query, q);
            }
            by_v_q.insert(vid.clone(), qmap);
        }

        let base_bytes = loaded[&base_v_id].data_bytes;
        let mut base_meds = BTreeMap::new();
        for &q in &all_q {
            if let Some(e) = by_v_q[&base_v_id].get(&q).copied()
                && e.error.is_none()
                && let Some(m) = e.median_ms
            {
                base_meds.insert(q, m);
            }
        }

        let distinct_machines: BTreeSet<&str> = machines.values().map(String::as_str).collect();
        let dataset_machine = if distinct_machines.is_empty() {
            None
        } else if distinct_machines.len() == 1 {
            Some((*distinct_machines.iter().next().unwrap()).to_string())
        } else {
            Some(format!(
                "MIXED ({})",
                distinct_machines.iter().copied().collect::<Vec<_>>().join(" | ")
            ))
        };

        println!("\n=== {title} — {tag} ({} queries) ===", all_q.len());
        if let Some(ref m) = dataset_machine {
            println!("Machine: {m}");
        }
        if instance_types.len() > 1 {
            let list: Vec<&str> = instance_types.iter().map(String::as_str).collect();
            eprintln!(
                "WARNING: {title} / {tag} mixes EC2 instance types ({}); variant timings may not be apples-to-apples!",
                list.join(", ")
            );
        }
        let hdr = format!(
            "{:<26} {:>10} {:>8} {:>9} {:>11} {:>9} {:>8}",
            "Variant", "Size (GiB)", "vs base", "Enc MB/s", "Total (ms)", "Geomean", "Speedup"
        );
        println!("{hdr}");
        println!("{}", "-".repeat(hdr.len()));

        md_lines.push(format!("## {tag} ({} queries)", all_q.len()));
        md_lines.push(String::new());
        if let Some(ref m) = dataset_machine {
            md_lines.push(format!("**Machine:** {m}"));
            md_lines.push(String::new());
        }
        md_lines.push(
            "| Variant | Size (GiB) | vs Baseline | Encode (MB/s) | Total (ms) | Geomean (ms) | Speedup |"
                .to_string(),
        );
        md_lines.push("|---|---:|---:|---:|---:|---:|---:|".to_string());

        let mut mismatches = Vec::new();
        let mut chart_variants: Vec<ChartVariantSummary> = Vec::new();
        let mut chart_queries: Vec<ChartQueryPoint> = Vec::new();
        for v in &present {
            let vid = &v.id;
            let label = v.display_label();
            let rep = &loaded[vid];
            let size_gib = rep.data_bytes as f64 / (1024.0_f64.powi(3));
            let size_ratio = if base_bytes > 0 {
                rep.data_bytes as f64 / base_bytes as f64
            } else {
                0.0
            };
            let enc_mbs = conv
                .get(vid)
                .and_then(|c| c.as_ref())
                .and_then(|c| c.encode_mb_s);

            let mut meds = Vec::new();
            let mut sp_logs = Vec::new();
            for &q in &all_q {
                let Some(entry) = by_v_q[vid].get(&q).copied() else {
                    continue;
                };
                if entry.error.is_some() {
                    continue;
                }
                let Some(med) = entry.median_ms else {
                    continue;
                };
                meds.push(med);
                if let Some(&bm) = base_meds.get(&q)
                    && bm > 0.0
                    && med > 0.0
                {
                    sp_logs.push((bm / med).ln());
                }
                if let Some(base_entry) = by_v_q[&base_v_id].get(&q).copied()
                    && base_entry.error.is_none()
                    && let (Some(br), Some(er)) = (base_entry.row_count, entry.row_count)
                    && br != er
                {
                    mismatches.push(format!("{tag} Q{q}: {vid} ({er}) vs {base_v_id} ({br})"));
                }
                let sp_q = base_meds
                    .get(&q)
                    .copied()
                    .filter(|&bm| bm > 0.0 && med > 0.0)
                    .map(|bm| bm / med);
                chart_queries.push(ChartQueryPoint {
                    query: q,
                    variant_id: vid.clone(),
                    median_ms: med,
                    speedup_vs_base: sp_q,
                });
                let min_s = entry
                    .min_ms
                    .map(|m| format!("{m:.4}"))
                    .unwrap_or_default();
                let rc_s = entry.row_count.map(|r| r.to_string()).unwrap_or_default();
                per_query_csv.push(format!(
                    "{},{},{},{},{},{},{:.4},{},{}",
                    csv_escape(name),
                    csv_escape(&tag),
                    csv_escape(vid),
                    csv_escape(label),
                    csv_escape(&v.format),
                    q,
                    med,
                    min_s,
                    rc_s
                ));
            }

            let total_ms: f64 = meds.iter().sum();
            let pos_meds: Vec<f64> = meds.iter().copied().filter(|&m| m > 0.0).collect();
            let geo_ms = if !pos_meds.is_empty() {
                (pos_meds.iter().map(|m| m.ln()).sum::<f64>() / pos_meds.len() as f64).exp()
            } else {
                0.0
            };
            let speedup = if !sp_logs.is_empty() {
                (sp_logs.iter().sum::<f64>() / sp_logs.len() as f64).exp()
            } else {
                0.0
            };

            let enc_s = enc_mbs
                .map(|m| format!("{m:.1}"))
                .unwrap_or_else(|| "-".to_string());
            println!(
                "{:<26} {:>10.2} {:>7.2}x {:>9} {:>11.2} {:>9.2} {:>7.2}x",
                label, size_gib, size_ratio, enc_s, total_ms, geo_ms, speedup
            );
            md_lines.push(format!(
                "| `{label}` | {size_gib:.2} | {size_ratio:.2}x | {enc_s} | {} | {geo_ms:.2} | {speedup:.2}x |",
                format_commas_2dp(total_ms)
            ));
            let machine_s = machines.get(vid).map(String::as_str).unwrap_or("");
            summary_csv.push(format!(
                "{},{},{},{},{},{},{},{:.4},{:.4},{},{},{:.2},{:.2},{:.4}",
                csv_escape(name),
                csv_escape(&tag),
                csv_escape(vid),
                csv_escape(label),
                csv_escape(&v.format),
                csv_escape(machine_s),
                rep.data_bytes,
                size_gib,
                size_ratio,
                enc_mbs.map(|m| format!("{m:.2}")).unwrap_or_default(),
                meds.len(),
                total_ms,
                geo_ms,
                speedup
            ));
            chart_variants.push(ChartVariantSummary {
                id: vid.clone(),
                label: label.to_string(),
                size_gib,
                size_ratio,
                encode_mb_s: enc_mbs,
                total_ms,
                geomean_ms: geo_ms,
                speedup,
            });
        }
        chart_datasets.push(ChartDataset {
            tag: tag.clone(),
            num_queries: all_q.len(),
            baseline_id: base_v_id.clone(),
            machine: dataset_machine,
            variants: chart_variants,
            per_query: chart_queries,
        });
        md_lines.push(String::new());
        if !mismatches.is_empty() {
            println!(
                "  WARNING: row count mismatches: {}",
                mismatches[..mismatches.len().min(5)].join("; ")
            );
        }
    }

    if write_exports {
        fs::write(out_dir.join("summary.md"), format!("{}\n", md_lines.join("\n")))?;
        if summary_csv.len() > 1 {
            fs::write(
                out_dir.join("summary.csv"),
                format!("{}\n", summary_csv.join("\n")),
            )?;
        }
        if per_query_csv.len() > 1 {
            fs::write(
                out_dir.join("per_query.csv"),
                format!("{}\n", per_query_csv.join("\n")),
            )?;
        }
        write_charts(&out_dir, title, &spec.description, &chart_datasets)?;
        let rel_out = out_dir.strip_prefix(root).unwrap_or(&out_dir);
        println!(
            "\nExported tables, CSVs, SVGs, and report.html to {}/",
            rel_out.display()
        );
    }
    Ok(())
}
