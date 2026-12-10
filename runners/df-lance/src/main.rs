use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatchIterator;
use clap::{Parser, Subcommand, ValueEnum};
use datafusion::prelude::{SessionConfig, SessionContext};
use lance::dataset::{Dataset, WriteMode, WriteParams};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;

#[derive(Parser)]
#[command(name = "df-lance")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Convert Parquet file(s) into Lance dataset(s)
    Convert {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        output: PathBuf,
        /// Cast Binary/LargeBinary/BinaryView columns to Utf8 (needed for ClickBench hits.parquet)
        #[arg(long)]
        binary_as_string: bool,
        #[arg(long)]
        report: Option<PathBuf>,
    },
    /// Run TPC-H or ClickBench SQL queries on Lance dataset(s) using DataFusion
    Bench {
        #[arg(long, value_enum)]
        suite: Suite,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        queries_dir: PathBuf,
        #[arg(long)]
        queries: Option<String>,
        #[arg(long, default_value_t = 1)]
        warmup: usize,
        #[arg(long, default_value_t = 3)]
        iterations: usize,
        #[arg(long)]
        partitions: Option<usize>,
        #[arg(long)]
        output: Option<PathBuf>,
    },
}

#[derive(Copy, Clone, Debug, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Suite {
    Tpch,
    Clickbench,
    Searchbench,
    Blockchain,
}

#[derive(Serialize)]
struct ConvertReport {
    format: String,
    input_bytes: u64,
    output_bytes: u64,
    conversion_secs: f64,
    files: Vec<FileStat>,
}

#[derive(Serialize)]
struct FileStat {
    name: String,
    input_bytes: u64,
    output_bytes: u64,
}

#[derive(Serialize)]
struct BenchReport {
    suite: Suite,
    format: String,
    engine: String,
    warmup: usize,
    iterations: usize,
    data_bytes: u64,
    queries: Vec<QueryReport>,
}

#[derive(Serialize)]
struct QueryReport {
    query: usize,
    times_ms: Vec<f64>,
    median_ms: Option<f64>,
    min_ms: Option<f64>,
    mean_ms: Option<f64>,
    row_count: Option<usize>,
    error: Option<String>,
}

const HITS_VIEW_DDL: &str = r#"CREATE VIEW hits AS
SELECT * EXCEPT ("EventDate"),
       CAST(CAST("EventDate" AS INTEGER) AS DATE) AS "EventDate"
FROM hits_raw"#;

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Convert {
            input,
            output,
            binary_as_string,
            report,
        } => run_convert(&input, &output, binary_as_string, report.as_deref()).await,
        Commands::Bench {
            suite,
            data_dir,
            queries_dir,
            queries,
            warmup,
            iterations,
            partitions,
            output,
        } => {
            run_bench(
                suite,
                &data_dir,
                &queries_dir,
                queries.as_deref(),
                warmup,
                iterations,
                partitions,
                output.as_deref(),
            )
            .await
        }
    }
}

fn transform_schema(schema: &Schema, binary_as_string: bool) -> SchemaRef {
    if !binary_as_string {
        return Arc::new(schema.clone());
    }
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            let dt = match f.data_type() {
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView => DataType::Utf8,
                other => other.clone(),
            };
            Arc::new(Field::new(f.name(), dt, f.is_nullable()).with_metadata(f.metadata().clone()))
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn transform_batch(
    batch: RecordBatch,
    target_schema: &SchemaRef,
    binary_as_string: bool,
) -> std::result::Result<RecordBatch, arrow::error::ArrowError> {
    if !binary_as_string {
        return Ok(batch);
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (col, field) in batch.columns().iter().zip(target_schema.fields()) {
        if col.data_type() != field.data_type() {
            cols.push(cast(col, field.data_type())?);
        } else {
            cols.push(col.clone());
        }
    }
    RecordBatch::try_new(target_schema.clone(), cols)
}

fn dir_size_bytes(path: &Path) -> Result<u64> {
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

fn collect_parquet_files(input: &Path) -> Result<Vec<PathBuf>> {
    if input.is_file() {
        return Ok(vec![input.to_path_buf()]);
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(input).with_context(|| format!("reading {}", input.display()))? {
        let path = entry?.path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("parquet") {
            files.push(path);
        }
    }
    files.sort();
    if files.is_empty() {
        bail!("no .parquet files found under {}", input.display());
    }
    Ok(files)
}

async fn write_parquet_to_lance(
    src: &Path,
    dst: &Path,
    binary_as_string: bool,
    mode: WriteMode,
) -> Result<()> {
    let file = File::open(src).with_context(|| format!("opening {}", src.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let target_schema = transform_schema(builder.schema(), binary_as_string);
    let reader = builder.with_batch_size(65_536).build()?;

    let schema_iter = target_schema.clone();
    let iter = reader.map(move |res| {
        let batch = res?;
        transform_batch(batch, &schema_iter, binary_as_string)
    });
    let batch_reader = RecordBatchIterator::new(iter, target_schema);

    let params = WriteParams {
        mode,
        ..Default::default()
    };
    let uri = dst.to_string_lossy();
    Dataset::write(batch_reader, uri.as_ref(), Some(params)).await?;
    Ok(())
}

async fn run_convert(
    input: &Path,
    output: &Path,
    binary_as_string: bool,
    report_path: Option<&Path>,
) -> Result<()> {
    fs::create_dir_all(output)?;
    let files = collect_parquet_files(input)?;
    let start = Instant::now();
    let mut total_in = 0u64;
    let mut total_out = 0u64;
    let mut stats = Vec::new();

    for src in &files {
        let stem = src
            .file_stem()
            .and_then(|s| s.to_str())
            .context("invalid parquet filename")?;
        let dst = output.join(format!("{stem}.lance"));
        eprintln!("[convert:lance] {} -> {}", src.display(), dst.display());
        write_parquet_to_lance(src, &dst, binary_as_string, WriteMode::Overwrite).await?;

        let in_bytes = fs::metadata(src)?.len();
        let out_bytes = dir_size_bytes(&dst)?;
        total_in += in_bytes;
        total_out += out_bytes;
        stats.push(FileStat {
            name: format!("{stem}.lance"),
            input_bytes: in_bytes,
            output_bytes: out_bytes,
        });
    }

    let report = ConvertReport {
        format: "lance".to_string(),
        input_bytes: total_in,
        output_bytes: total_out,
        conversion_secs: start.elapsed().as_secs_f64(),
        files: stats,
    };
    let json = serde_json::to_string_pretty(&report)?;
    if let Some(p) = report_path {
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(p, &json)?;
    } else {
        println!("{json}");
    }
    Ok(())
}

fn discover_queries(queries_dir: &Path, filter: Option<&str>) -> Result<Vec<(usize, PathBuf)>> {
    if let Some(csv) = filter {
        let mut out = Vec::new();
        for tok in csv.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let q: usize = tok.parse().with_context(|| format!("invalid query id {tok}"))?;
            let path = queries_dir.join(format!("q{q}.sql"));
            if !path.exists() {
                bail!("query file not found: {}", path.display());
            }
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

fn split_sql_statements(sql: &str) -> Vec<String> {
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

#[allow(clippy::too_many_arguments)]
async fn run_bench(
    suite: Suite,
    data_dir: &Path,
    queries_dir: &Path,
    queries_filter: Option<&str>,
    warmup: usize,
    iterations: usize,
    partitions: Option<usize>,
    output_path: Option<&Path>,
) -> Result<()> {
    let mut config = SessionConfig::new();
    if let Some(p) = partitions {
        config = config.with_target_partitions(p);
    }
    let ctx = SessionContext::new_with_config(config);

    match suite {
        Suite::Tpch | Suite::Blockchain => {
            for entry in fs::read_dir(data_dir)? {
                let path = entry?.path();
                if path.is_dir() && path.extension().and_then(|e| e.to_str()) == Some("lance") {
                    let name = path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .context("invalid lance dataset name")?;
                    let ds = Dataset::open(path.to_string_lossy().as_ref()).await?;
                    ctx.register_table(name, Arc::new(ds))?;
                }
            }
        }
        Suite::Clickbench => {
            let ds_path = data_dir.join("hits.lance");
            let ds = Dataset::open(ds_path.to_string_lossy().as_ref()).await?;
            ctx.register_table("hits_raw", Arc::new(ds))?;
            let schema = ctx.table("hits_raw").await?.schema().clone();
            let needs_date_cast = schema
                .field_with_unqualified_name("EventDate")
                .map(|f| matches!(f.data_type(), DataType::UInt16 | DataType::Int16 | DataType::Int32))
                .unwrap_or(false);
            if needs_date_cast {
                ctx.sql(HITS_VIEW_DDL).await?.collect().await?;
            } else {
                ctx.sql("CREATE VIEW hits AS SELECT * FROM hits_raw")
                    .await?
                    .collect()
                    .await?;
            }
        }
        Suite::Searchbench => {
            let ds_path = data_dir.join("hits.lance");
            let ds = Dataset::open(ds_path.to_string_lossy().as_ref()).await?;
            ctx.register_table("hits", Arc::new(ds))?;
        }
    }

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
                match ctx.sql(stmt).await {
                    Ok(df) => match df.collect().await {
                        Ok(batches) => {
                            last_rows = batches.iter().map(RecordBatch::num_rows).sum();
                        }
                        Err(e) => {
                            run_err = Some(e.to_string());
                            break;
                        }
                    },
                    Err(e) => {
                        run_err = Some(e.to_string());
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

        let (median_ms, min_ms, mean_ms) = if !times_ms.is_empty() {
            let mut sorted = times_ms.clone();
            sorted.sort_by(|a, b| a.total_cmp(b));
            let med = sorted[sorted.len() / 2];
            let min = sorted[0];
            let mean = times_ms.iter().sum::<f64>() / times_ms.len() as f64;
            (Some(med), Some(min), Some(mean))
        } else {
            (None, None, None)
        };

        if let Some(ref e) = err_msg {
            eprintln!("[lance:q{qnum}] ERROR: {e}");
        } else {
            eprintln!(
                "[lance:q{qnum}] median={:.2}ms min={:.2}ms rows={}",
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

    let report = BenchReport {
        suite,
        format: "lance".to_string(),
        engine: "datafusion-55".to_string(),
        warmup,
        iterations,
        data_bytes: dir_size_bytes(data_dir)?,
        queries: results,
    };
    let json = serde_json::to_string_pretty(&report)?;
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
