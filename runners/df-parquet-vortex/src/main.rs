use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use clap::{Parser, Subcommand, ValueEnum};
use datafusion::common::GetExt;
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use serde::Serialize;
use vortex::VortexSessionDefault;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::error::VortexError;
use vortex::file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::session::VortexSession;
use vortex_arrow::ArrowSessionExt;
use vortex_btrblocks::schemes::string as btr_string;
use vortex_btrblocks::{BtrBlocksCompressorBuilder, SchemeExt};
use vortex_datafusion::{VortexFormatFactory, VortexTableOptions};

#[derive(Parser)]
#[command(name = "df-parquet-vortex")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Convert Parquet file(s) into a target columnar format
    Convert {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, value_enum)]
        format: Format,
        /// Cast Binary/LargeBinary/BinaryView columns to Utf8 (needed for ClickBench hits.parquet)
        #[arg(long)]
        binary_as_string: bool,
        #[arg(long)]
        report: Option<PathBuf>,
    },
    /// Run TPC-H or ClickBench SQL queries using DataFusion
    Bench {
        #[arg(long, value_enum)]
        suite: Suite,
        #[arg(long, value_enum)]
        format: Format,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        queries_dir: PathBuf,
        /// Comma-separated query numbers (e.g. 1,6,14). Defaults to all queries in queries_dir.
        #[arg(long)]
        queries: Option<String>,
        #[arg(long, default_value_t = 1)]
        warmup: usize,
        #[arg(long, default_value_t = 3)]
        iterations: usize,
        #[arg(long)]
        partitions: Option<usize>,
        /// Enable Parquet filter pushdown & reordering (default: true)
        #[arg(long, default_value_t = true)]
        pushdown: bool,
        #[arg(long)]
        output: Option<PathBuf>,
    },
}

#[derive(Copy, Clone, Debug, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Format {
    ParquetSnappy,
    ParquetZstd,
    ParquetFrse,
    ParquetFrseZstd,
    ParquetFrseHybrid,
    Vortex,
    VortexFrse,
}

impl Format {
    fn as_str(self) -> &'static str {
        match self {
            Format::ParquetSnappy => "parquet-snappy",
            Format::ParquetZstd => "parquet-zstd",
            Format::ParquetFrse => "parquet-frse",
            Format::ParquetFrseZstd => "parquet-frse-zstd",
            Format::ParquetFrseHybrid => "parquet-frse-hybrid",
            Format::Vortex => "vortex",
            Format::VortexFrse => "vortex-frse",
        }
    }

    fn is_vortex(self) -> bool {
        matches!(self, Format::Vortex | Format::VortexFrse)
    }

    fn file_ext(self) -> &'static str {
        if self.is_vortex() {
            "vortex"
        } else {
            "parquet"
        }
    }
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
            format,
            binary_as_string,
            report,
        } => run_convert(&input, &output, format, binary_as_string, report.as_deref()).await,
        Commands::Bench {
            suite,
            format,
            data_dir,
            queries_dir,
            queries,
            warmup,
            iterations,
            partitions,
            pushdown,
            output,
        } => {
            run_bench(
                suite,
                format,
                &data_dir,
                &queries_dir,
                queries.as_deref(),
                warmup,
                iterations,
                partitions,
                pushdown,
                output.as_deref(),
            )
            .await
        }
    }
}

fn is_string_or_binary(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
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
) -> Result<RecordBatch> {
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
    Ok(RecordBatch::try_new(target_schema.clone(), cols)?)
}

fn build_parquet_props(format: Format, schema: &Schema) -> WriterProperties {
    let mut builder = WriterProperties::builder();
    match format {
        Format::ParquetSnappy => {
            builder = builder.set_compression(Compression::SNAPPY);
        }
        Format::ParquetZstd => {
            builder = builder.set_compression(Compression::ZSTD(ZstdLevel::default()));
        }
        Format::ParquetFrse => {
            builder = builder.set_compression(Compression::UNCOMPRESSED);
            for field in schema.fields() {
                if is_string_or_binary(field.data_type()) {
                    let col = ColumnPath::from(field.name().as_str());
                    builder = builder
                        .set_column_dictionary_enabled(col.clone(), false)
                        .set_column_encoding(col, Encoding::FRSE);
                }
            }
        }
        Format::ParquetFrseZstd => {
            builder = builder.set_compression(Compression::ZSTD(ZstdLevel::default()));
            for field in schema.fields() {
                if is_string_or_binary(field.data_type()) {
                    let col = ColumnPath::from(field.name().as_str());
                    builder = builder
                        .set_column_dictionary_enabled(col.clone(), false)
                        .set_column_encoding(col, Encoding::FRSE);
                }
            }
        }
        Format::ParquetFrseHybrid => {
            builder = builder.set_compression(Compression::ZSTD(ZstdLevel::default()));
            for field in schema.fields() {
                if is_string_or_binary(field.data_type()) {
                    let col = ColumnPath::from(field.name().as_str());
                    builder = builder
                        .set_column_dictionary_enabled(col.clone(), false)
                        .set_column_encoding(col.clone(), Encoding::FRSE)
                        .set_column_compression(col, Compression::UNCOMPRESSED);
                }
            }
        }
        Format::Vortex | Format::VortexFrse => unreachable!(),
    }
    builder.build()
}

fn collect_parquet_files(input: &Path) -> Result<Vec<PathBuf>> {
    if input.is_file() {
        return Ok(vec![input.to_path_buf()]);
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(input).with_context(|| format!("reading {}", input.display()))? {
        let entry = entry?;
        let path = entry.path();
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

async fn convert_one_file(
    src: &Path,
    dst: &Path,
    format: Format,
    binary_as_string: bool,
) -> Result<()> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }

    let file = File::open(src).with_context(|| format!("opening {}", src.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let target_schema = transform_schema(builder.schema(), binary_as_string);
    let reader = builder.with_batch_size(65_536).build()?;

    if format.is_vortex() {
        let session = VortexSession::default();
        let dtype = session
            .arrow()
            .from_arrow_schema(&target_schema)
            .map_err(|e| anyhow::anyhow!("vortex schema error: {e}"))?;
        let session_iter = session.clone();
        let schema_iter = target_schema.clone();
        let stream = ArrayStreamAdapter::new(
            dtype,
            futures::stream::iter(reader.map(move |batch_res| {
                let batch = batch_res.map_err(|e| VortexError::from(std::io::Error::other(e)))?;
                let batch = transform_batch(batch, &schema_iter, binary_as_string)
                    .map_err(|e| VortexError::from(std::io::Error::other(e)))?;
                session_iter
                    .arrow()
                    .from_arrow_record_batch(batch, &schema_iter)
            })),
        );
        let mut out_file = tokio::fs::File::create(dst).await?;
        let mut write_opts = session.write_options();
        match format {
            Format::Vortex => {
                let plain_btr = BtrBlocksCompressorBuilder::from_session(&session)
                    .exclude_schemes([btr_string::FrseScheme::DEFAULT.id()]);
                let plain_strategy = WriteStrategyBuilder::from_session(&session)
                    .with_btrblocks_builder(plain_btr)
                    .build();
                write_opts = write_opts.with_strategy(plain_strategy);
            }
            Format::VortexFrse => {
                // Default session strategy has FRSE enabled alongside native BtrBlocks schemes.
            }
            _ => unreachable!(),
        }
        write_opts
            .write(&mut out_file, stream)
            .await
            .map_err(|e| anyhow::anyhow!("vortex write error: {e}"))?;
    } else {
        let props = build_parquet_props(format, &target_schema);
        let out_file = File::create(dst)?;
        let mut writer = ArrowWriter::try_new(out_file, target_schema.clone(), Some(props))?;
        for batch in reader {
            let batch = transform_batch(batch?, &target_schema, binary_as_string)?;
            writer.write(&batch)?;
        }
        writer.close()?;
    }

    Ok(())
}

async fn run_convert(
    input: &Path,
    output: &Path,
    format: Format,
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
        let rel = if input.is_dir() {
            src.strip_prefix(input).unwrap_or(src)
        } else {
            Path::new(src.file_name().unwrap())
        };
        let mut dst = output.join(rel);
        dst.set_extension(format.file_ext());

        eprintln!(
            "[convert:{}] {} -> {}",
            format.as_str(),
            src.display(),
            dst.display()
        );
        convert_one_file(src, &dst, format, binary_as_string).await?;

        let in_bytes = fs::metadata(src)?.len();
        let out_bytes = fs::metadata(&dst)?.len();
        total_in += in_bytes;
        total_out += out_bytes;
        stats.push(FileStat {
            name: rel.to_string_lossy().to_string(),
            input_bytes: in_bytes,
            output_bytes: out_bytes,
        });
    }

    let report = ConvertReport {
        format: format.as_str().to_string(),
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

async fn register_table_for_format(
    ctx: &SessionContext,
    table_name: &str,
    path: &Path,
    format: Format,
) -> Result<()> {
    let abs = fs::canonicalize(path)?;
    if format.is_vortex() {
        let location = abs.to_string_lossy();
        let sql = format!(
            "CREATE EXTERNAL TABLE \"{table_name}\" STORED AS VORTEX LOCATION '{location}'"
        );
        ctx.sql(&sql).await?.collect().await?;
    } else {
        ctx.register_parquet(
            table_name,
            abs.to_string_lossy().as_ref(),
            ParquetReadOptions::default(),
        )
        .await?;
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
    format: Format,
    data_dir: &Path,
    queries_dir: &Path,
    queries_filter: Option<&str>,
    warmup: usize,
    iterations: usize,
    partitions: Option<usize>,
    pushdown: bool,
    output_path: Option<&Path>,
) -> Result<()> {
    let mut config = SessionConfig::new();
    if let Some(p) = partitions {
        config = config.with_target_partitions(p);
    }
    {
        let parquet_opts = &mut config.options_mut().execution.parquet;
        parquet_opts.pushdown_filters = pushdown;
        parquet_opts.reorder_filters = pushdown;
        parquet_opts.schema_force_view_types = true;
    }

    let mut vortex_opts = VortexTableOptions::default();
    vortex_opts.scan_v2 = true;
    let factory = Arc::new(VortexFormatFactory::new().with_options(vortex_opts));
    let mut state_builder = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        );
    if let Some(file_formats) = state_builder.file_formats() {
        file_formats.push(factory.clone() as _);
    }
    let ctx = SessionContext::new_with_state(state_builder.build());

    match suite {
        Suite::Tpch | Suite::Blockchain => {
            let ext = format.file_ext();
            for entry in fs::read_dir(data_dir)? {
                let path = entry?.path();
                if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some(ext) {
                    let name = path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .context("invalid table filename")?;
                    register_table_for_format(&ctx, name, &path, format).await?;
                } else if path.is_dir() {
                    let name = path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .context("invalid table dirname")?;
                    register_table_for_format(&ctx, name, &path, format).await?;
                }
            }
        }
        Suite::Clickbench => {
            let ext = format.file_ext();
            let single = data_dir.join(format!("hits.{ext}"));
            let target = if single.exists() {
                single
            } else {
                data_dir.to_path_buf()
            };
            register_table_for_format(&ctx, "hits_raw", &target, format).await?;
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
            let ext = format.file_ext();
            let single = data_dir.join(format!("hits.{ext}"));
            let target = if single.exists() {
                single
            } else {
                data_dir.to_path_buf()
            };
            register_table_for_format(&ctx, "hits", &target, format).await?;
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
            eprintln!("[{}:q{qnum}] ERROR: {e}", format.as_str());
        } else {
            eprintln!(
                "[{}:q{qnum}] median={:.2}ms min={:.2}ms rows={}",
                format.as_str(),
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
        format: format.as_str().to_string(),
        engine: "datafusion-56".to_string(),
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
