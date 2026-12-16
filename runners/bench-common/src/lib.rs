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
    let mut stmts = Vec::new();
    let mut current = String::new();
    let mut chars = sql.chars().peekable();
    let mut in_single_quote = false;
    let mut in_double_quote = false;

    while let Some(c) = chars.next() {
        if in_single_quote {
            current.push(c);
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    current.push(chars.next().unwrap());
                } else {
                    in_single_quote = false;
                }
            }
        } else if in_double_quote {
            current.push(c);
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    current.push(chars.next().unwrap());
                } else {
                    in_double_quote = false;
                }
            }
        } else {
            match c {
                '\'' => {
                    in_single_quote = true;
                    current.push(c);
                }
                '"' => {
                    in_double_quote = true;
                    current.push(c);
                }
                '-' if chars.peek() == Some(&'-') => {
                    chars.next();
                    while let Some(&nc) = chars.peek() {
                        if nc == '\n' {
                            break;
                        }
                        chars.next();
                    }
                }
                '/' if chars.peek() == Some(&'*') => {
                    chars.next();
                    while let Some(bc) = chars.next() {
                        if bc == '*' && chars.peek() == Some(&'/') {
                            chars.next();
                            break;
                        }
                    }
                    current.push(' ');
                }
                ';' => {
                    let trimmed = current.trim();
                    if !trimmed.is_empty() {
                        stmts.push(trimmed.to_string());
                    }
                    current.clear();
                }
                _ => current.push(c),
            }
        }
    }

    let trimmed = current.trim();
    if !trimmed.is_empty() {
        stmts.push(trimmed.to_string());
    }
    stmts
}

pub fn compute_timing_stats(times_ms: &[f64]) -> (Option<f64>, Option<f64>, Option<f64>) {
    if times_ms.is_empty() {
        return (None, None, None);
    }
    let mut sorted = times_ms.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let n = sorted.len();
    let med = if n % 2 == 0 {
        (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
    } else {
        sorted[n / 2]
    };
    let min = sorted[0];
    let mean = times_ms.iter().sum::<f64>() / n as f64;
    (Some(med), Some(min), Some(mean))
}

pub fn write_json_or_stdout<T: Serialize>(report: &T, output_path: Option<&Path>) -> Result<()> {
    let json = serde_json::to_string_pretty(report)?;
    if let Some(p) = output_path {
        if let Some(parent) = p.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(p, &json)?;
    } else {
        println!("{json}");
    }
    Ok(())
}

fn is_ddl_statement(stmt: &str) -> bool {
    let first_word = stmt.split_whitespace().next().unwrap_or("");
    first_word.eq_ignore_ascii_case("CREATE") || first_word.eq_ignore_ascii_case("DROP")
}

fn is_drop_statement(stmt: &str) -> bool {
    let first_word = stmt.split_whitespace().next().unwrap_or("");
    first_word.eq_ignore_ascii_case("DROP")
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
            let mut query_rows: Option<usize> = None;
            let mut run_err = None;
            for (stmt_idx, stmt) in stmts.iter().enumerate() {
                match exec_stmt(stmt).await {
                    Ok(rows) => {
                        last_rows = rows;
                        if !is_ddl_statement(stmt) {
                            query_rows = Some(rows);
                        }
                    }
                    Err(e) => {
                        run_err = Some(e);
                        for cleanup_stmt in &stmts[stmt_idx + 1..] {
                            if is_drop_statement(cleanup_stmt) {
                                let _ = exec_stmt(cleanup_stmt).await;
                            }
                        }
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
                row_count = Some(query_rows.unwrap_or(last_rows));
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
    fn splits_sql_preserves_quotes_and_strips_block_comments() {
        let sql = "SELECT 'a--b;c', 'it''s; -- ok', \"col;name\" FROM t /* block; -- comment */ WHERE x = \"a\"\"b\";\nSELECT/*c*/2;";
        assert_eq!(
            split_sql_statements(sql),
            vec![
                "SELECT 'a--b;c', 'it''s; -- ok', \"col;name\" FROM t   WHERE x = \"a\"\"b\"",
                "SELECT 2"
            ]
        );
    }

    #[test]
    fn computes_timing_stats() {
        assert_eq!(compute_timing_stats(&[]), (None, None, None));
        let (med, min, mean) = compute_timing_stats(&[30.0, 10.0, 20.0]);
        assert_eq!(med, Some(20.0));
        assert_eq!(min, Some(10.0));
        assert_eq!(mean, Some(20.0));

        let (med_even, min_even, mean_even) = compute_timing_stats(&[40.0, 10.0, 30.0, 20.0]);
        assert_eq!(med_even, Some(25.0));
        assert_eq!(min_even, Some(10.0));
        assert_eq!(mean_even, Some(25.0));
    }

    #[test]
    fn writes_json_to_bare_relative_filename() {
        let dir = std::env::temp_dir().join(format!(
            "bench-common-bare-output-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let prev_dir = std::env::current_dir().unwrap();
        std::env::set_current_dir(&dir).unwrap();
        let res = write_json_or_stdout(&serde_json::json!({"ok": true}), Some(Path::new("report.json")));
        std::env::set_current_dir(&prev_dir).unwrap();

        res.unwrap();
        let written = fs::read_to_string(dir.join("report.json")).unwrap();
        assert!(written.contains("\"ok\": true"));

        let _ = fs::remove_dir_all(&dir);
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
