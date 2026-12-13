use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use serde::Serialize;

pub const HITS_VIEW_DDL: &str = r#"CREATE VIEW hits AS
SELECT * EXCEPT ("EventDate"),
       CAST(CAST("EventDate" AS INTEGER) AS DATE) AS "EventDate"
FROM hits_raw"#;

pub const HITS_VIEW_PASSTHROUGH_DDL: &str = "CREATE VIEW hits AS SELECT * FROM hits_raw";

#[derive(Copy, Clone, Debug, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Suite {
    Tpch,
    Clickbench,
    Searchbench,
    Blockchain,
}

#[derive(Args, Debug, Clone)]
pub struct CommonBenchArgs {
    #[arg(long, value_enum)]
    pub suite: Suite,
    #[arg(long)]
    pub data_dir: PathBuf,
    #[arg(long)]
    pub queries_dir: PathBuf,
    /// Comma-separated query numbers (e.g. 1,6,14). Defaults to all queries in queries_dir.
    #[arg(long)]
    pub queries: Option<String>,
    #[arg(long, default_value_t = 1)]
    pub warmup: usize,
    #[arg(long, default_value_t = 3)]
    pub iterations: usize,
    #[arg(long)]
    pub partitions: Option<usize>,
    #[arg(long)]
    pub output: Option<PathBuf>,
}

#[derive(Serialize)]
pub struct ConvertReport {
    pub format: String,
    pub input_bytes: u64,
    pub output_bytes: u64,
    pub conversion_secs: f64,
    pub files: Vec<FileStat>,
}

#[derive(Serialize)]
pub struct FileStat {
    pub name: String,
    pub input_bytes: u64,
    pub output_bytes: u64,
}

#[derive(Serialize)]
pub struct BenchReport {
    pub suite: Suite,
    pub format: String,
    pub engine: String,
    pub warmup: usize,
    pub iterations: usize,
    pub data_bytes: u64,
    pub queries: Vec<QueryReport>,
}

#[derive(Serialize)]
pub struct QueryReport {
    pub query: usize,
    pub times_ms: Vec<f64>,
    pub median_ms: Option<f64>,
    pub min_ms: Option<f64>,
    pub mean_ms: Option<f64>,
    pub row_count: Option<usize>,
    pub error: Option<String>,
}

pub fn dir_size_bytes(path: &Path) -> Result<u64> {
    if path.is_file() {
        return Ok(fs::metadata(path)?.len());
    }
    let mut total = 0u64;
    for entry in fs::read_dir(path)? {
        let p = entry?.path();
        if p.is_dir() {
            total += dir_size_bytes(&p)?;
        } else {
            total += fs::metadata(&p)?.len();
        }
    }
    Ok(total)
}

pub fn collect_parquet_files(input: &Path) -> Result<Vec<PathBuf>> {
    if input.is_file() {
        return Ok(vec![input.to_path_buf()]);
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(input).with_context(|| format!("reading {}", input.display()))? {
        let path = entry?.path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("parquet") {
            files.push(path);
        } else if path.is_dir() {
            // Support subdirectory-per-table layout (e.g. hits_partitioned/)
            for sub in fs::read_dir(&path)? {
                let sub_path = sub?.path();
                if sub_path.is_file()
                    && sub_path.extension().and_then(|e| e.to_str()) == Some("parquet")
                {
                    files.push(sub_path);
                }
            }
        }
    }
    files.sort();
    if files.is_empty() {
        bail!("no .parquet files found under {}", input.display());
    }
    Ok(files)
}

pub fn discover_queries(queries_dir: &Path, filter: Option<&str>) -> Result<Vec<(usize, PathBuf)>> {
    if let Some(csv) = filter {
        let mut out = Vec::new();
        for tok in csv.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let q: usize = tok
                .parse()
                .with_context(|| format!("invalid query id {tok}"))?;
            let plain = queries_dir.join(format!("q{q}.sql"));
            let padded = queries_dir.join(format!("q{q:02}.sql"));
            let path = if plain.exists() {
                plain
            } else if padded.exists() {
                padded
            } else {
                bail!("query file not found: {}", plain.display());
            };
            out.push((q, path));
        }
        return Ok(out);
    }

    let mut out = Vec::new();
    for entry in fs::read_dir(queries_dir)? {
        let path = entry?.path();
        if path.extension().and_then(|e| e.to_str()) != Some("sql") {
            continue;
        }
        if let Some(stem) = path.file_stem().and_then(|s| s.to_str())
            && let Some(num_str) = stem.strip_prefix('q')
            && let Ok(num) = num_str.parse::<usize>()
        {
            out.push((num, path));
        }
    }
    out.sort_by_key(|(n, _)| *n);
    Ok(out)
}

pub fn split_sql_statements(sql: &str) -> Vec<String> {
    let stripped = sql
        .lines()
        .map(|l| l.split("--").next().unwrap_or(""))
        .collect::<Vec<_>>()
        .join("\n");
    stripped
        .split(';')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

pub fn compute_timing_stats(times_ms: &[f64]) -> (Option<f64>, Option<f64>, Option<f64>) {
    if times_ms.is_empty() {
        return (None, None, None);
    }
    let mut sorted = times_ms.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let med = sorted[sorted.len() / 2];
    let min = sorted[0];
    let mean = times_ms.iter().sum::<f64>() / times_ms.len() as f64;
    (Some(med), Some(min), Some(mean))
}

pub fn write_json_or_stdout<T: Serialize>(report: &T, output_path: Option<&Path>) -> Result<()> {
    let json = serde_json::to_string_pretty(report)?;
    if let Some(p) = output_path {
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(p, &json)?;
    } else {
        println!("{json}");
    }
    Ok(())
}

pub async fn run_query_suite<F>(
    format_label: &str,
    queries_dir: &Path,
    queries_filter: Option<&str>,
    warmup: usize,
    iterations: usize,
    mut exec_stmt: F,
) -> Result<Vec<QueryReport>>
where
    F: AsyncFnMut(&str) -> std::result::Result<usize, String>,
{
    let queries = discover_queries(queries_dir, queries_filter)?;
    let mut results = Vec::with_capacity(queries.len());

    for (qnum, qpath) in queries {
        let raw_sql = fs::read_to_string(&qpath)?;
        let stmts = split_sql_statements(&raw_sql);
        let mut times_ms = Vec::with_capacity(iterations);
        let mut row_count = None;
        let mut err_msg = None;

        for run_idx in 0..(warmup + iterations) {
            let t0 = Instant::now();
            let mut last_rows = 0usize;
            let mut run_err = None;
            for stmt in &stmts {
                match exec_stmt(stmt).await {
                    Ok(rows) => last_rows = rows,
                    Err(e) => {
                        run_err = Some(e);
                        break;
                    }
                }
            }
            let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
            if let Some(e) = run_err {
                err_msg = Some(e);
                break;
            }
            if run_idx >= warmup {
                times_ms.push(elapsed_ms);
                row_count = Some(last_rows);
            }
        }

        let (median_ms, min_ms, mean_ms) = compute_timing_stats(&times_ms);
        if let Some(ref e) = err_msg {
            eprintln!("[{format_label}:q{qnum}] ERROR: {e}");
        } else {
            eprintln!(
                "[{format_label}:q{qnum}] median={:.2}ms min={:.2}ms rows={}",
                median_ms.unwrap_or(0.0),
                min_ms.unwrap_or(0.0),
                row_count.unwrap_or(0)
            );
        }

        results.push(QueryReport {
            query: qnum,
            times_ms,
            median_ms,
            min_ms,
            mean_ms,
            row_count,
            error: err_msg,
        });
    }

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_sql_and_strips_line_comments() {
        let sql = "-- header comment\nSELECT 1; -- inline\n\nSELECT 2;\n";
        assert_eq!(split_sql_statements(sql), vec!["SELECT 1", "SELECT 2"]);
    }

    #[test]
    fn computes_timing_stats() {
        assert_eq!(compute_timing_stats(&[]), (None, None, None));
        let (med, min, mean) = compute_timing_stats(&[30.0, 10.0, 20.0]);
        assert_eq!(med, Some(20.0));
        assert_eq!(min, Some(10.0));
        assert_eq!(mean, Some(20.0));
    }

    #[test]
    fn discovers_queries_plain_and_zero_padded() {
        let dir = std::env::temp_dir().join(format!("bench-common-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("q01.sql"), "SELECT 1;").unwrap();
        fs::write(dir.join("q10.sql"), "SELECT 10;").unwrap();
        fs::write(dir.join("notes.txt"), "ignored").unwrap();

        let all = discover_queries(&dir, None).unwrap();
        assert_eq!(all.iter().map(|(n, _)| *n).collect::<Vec<_>>(), vec![1, 10]);

        let filtered = discover_queries(&dir, Some("1, 10")).unwrap();
        assert_eq!(
            filtered.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
            vec![1, 10]
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
