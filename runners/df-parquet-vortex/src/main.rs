use std::collections::BTreeMap;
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
use futures::stream::{self, StreamExt};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use serde::Serialize;
use vortex::VortexSessionDefault;
use vortex::array::serde::SerializedArray;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::dtype::DType as VortexDType;
use vortex::error::VortexError;
use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::LayoutRef;
use vortex::layout::layouts::flat::Flat;
use vortex::layout::segments::SegmentId;
use vortex::session::VortexSession;
use vortex::session::registry::ReadContext;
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
    /// Inspect encodings chosen by BtrBlocks inside Vortex file(s)
    Inspect {
        #[arg(long)]
        data_dir: PathBuf,
        /// Include non-string/binary columns as well
        #[arg(long)]
        all_columns: bool,
        /// Output structured JSON instead of a human-readable table
        #[arg(long)]
        json: bool,
    },
}

#[derive(Copy, Clone, Debug, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Format {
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
        Commands::Inspect {
            data_dir,
            all_columns,
            json,
        } => run_inspect(&data_dir, all_columns, json).await,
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

#[derive(Default, Clone, Serialize)]
struct EncodingStats {
    chunks: usize,
    rows: u64,
    bytes: u64,
}

#[derive(Serialize)]
struct ColumnEncodingReport {
    column: String,
    dtype: String,
    is_string_or_binary: bool,
    total_bytes: u64,
    total_rows: u64,
    encodings: BTreeMap<String, EncodingStats>,
}

#[derive(Serialize)]
struct TableEncodingReport {
    table: String,
    file_bytes: u64,
    row_count: u64,
    columns: Vec<ColumnEncodingReport>,
}

#[derive(Serialize)]
struct InspectReport {
    data_dir: String,
    tables: Vec<TableEncodingReport>,
    summary_by_encoding: BTreeMap<String, EncodingStats>,
}

struct FlatChunkRef {
    column: String,
    dtype: String,
    is_string_or_binary: bool,
    layout_role: Option<String>,
    segment_id: SegmentId,
    segment_bytes: u64,
    row_count: u64,
    array_ctx: ReadContext,
    array_tree: Option<vortex::buffer::ByteBuffer>,
}

fn is_vortex_string_or_binary(dt: &VortexDType) -> bool {
    matches!(dt, VortexDType::Utf8(_) | VortexDType::Binary(_))
}

fn collect_vortex_files(input: &Path) -> Result<Vec<(String, PathBuf)>> {
    if input.is_file() {
        let name = input
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("table")
            .to_string();
        return Ok(vec![(name, input.to_path_buf())]);
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(input).with_context(|| format!("reading {}", input.display()))? {
        let path = entry?.path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("vortex") {
            let name = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("table")
                .to_string();
            files.push((name, path));
        } else if path.is_dir() {
            let dir_name = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("table")
                .to_string();
            for sub in fs::read_dir(&path)? {
                let sub_path = sub?.path();
                if sub_path.is_file()
                    && sub_path.extension().and_then(|e| e.to_str()) == Some("vortex")
                {
                    let sub_name = sub_path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .unwrap_or("part");
                    files.push((format!("{dir_name}/{sub_name}"), sub_path));
                }
            }
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    if files.is_empty() {
        bail!("no .vortex files found under {}", input.display());
    }
    Ok(files)
}

fn walk_layout_for_chunks(
    layout: &LayoutRef,
    col_path: &[String],
    col_dtype: Option<&VortexDType>,
    layout_role: Option<&str>,
    segment_lengths: &[u64],
    all_columns: bool,
    out: &mut Vec<FlatChunkRef>,
) -> Result<()> {
    let layout_id = layout.encoding_id().to_string();

    if let Some(flat) = layout.as_opt::<Flat>() {
        let effective_dtype = col_dtype.unwrap_or_else(|| layout.dtype());
        let is_str = is_vortex_string_or_binary(effective_dtype);
        if !all_columns && !is_str {
            return Ok(());
        }
        let seg_id = flat.segment_id();
        let seg_bytes = segment_lengths
            .get(*seg_id as usize)
            .copied()
            .unwrap_or(0);
        let col_name = if col_path.is_empty() {
            "<root>".to_string()
        } else {
            col_path.join(".")
        };
        out.push(FlatChunkRef {
            column: col_name,
            dtype: effective_dtype.to_string(),
            is_string_or_binary: is_str,
            layout_role: layout_role.map(str::to_string),
            segment_id: seg_id,
            segment_bytes: seg_bytes,
            row_count: layout.row_count(),
            array_ctx: flat.array_ctx().clone(),
            array_tree: flat.array_tree().cloned(),
        });
        return Ok(());
    }

    let children = layout
        .children()
        .map_err(|e| anyhow::anyhow!("layout children error: {e}"))?;
    let child_names: Vec<String> = layout.child_names().map(|n| n.to_string()).collect();

    if layout_id == "vortex.struct" {
        for (child, name) in children.into_iter().zip(child_names) {
            let mut next_path = col_path.to_vec();
            next_path.push(name);
            let next_dtype = if matches!(child.dtype(), VortexDType::Struct(_, _)) {
                None
            } else {
                Some(child.dtype())
            };
            walk_layout_for_chunks(
                &child,
                &next_path,
                next_dtype,
                layout_role,
                segment_lengths,
                all_columns,
                out,
            )?;
        }
    } else if layout_id == "vortex.zoned" {
        // Only inspect the data child (skip zone-map statistics tables).
        for (child, name) in children.into_iter().zip(child_names) {
            if name == "data" {
                walk_layout_for_chunks(
                    &child,
                    col_path,
                    col_dtype,
                    layout_role,
                    segment_lengths,
                    all_columns,
                    out,
                )?;
            }
        }
    } else if layout_id == "vortex.dict" {
        for (child, name) in children.into_iter().zip(child_names) {
            let role = match layout_role {
                Some(prev) => format!("{prev}.dict_layout[{name}]"),
                None => format!("dict_layout[{name}]"),
            };
            walk_layout_for_chunks(
                &child,
                col_path,
                col_dtype,
                Some(&role),
                segment_lengths,
                all_columns,
                out,
            )?;
        }
    } else {
        for child in children {
            walk_layout_for_chunks(
                &child,
                col_path,
                col_dtype,
                layout_role,
                segment_lengths,
                all_columns,
                out,
            )?;
        }
    }
    Ok(())
}

fn short_encoding_name(id: &str) -> &str {
    id.strip_prefix("vortex.")
        .or_else(|| id.strip_prefix("fastlanes."))
        .unwrap_or(id)
}

fn describe_serialized_array(parts: &SerializedArray, ctx: &ReadContext, depth: usize) -> String {
    let enc_str = ctx
        .resolve(parts.encoding_id())
        .map(|id| id.to_string())
        .unwrap_or_else(|| format!("unknown#{}", parts.encoding_id()));
    let short = short_encoding_name(&enc_str);

    if depth >= 2 || parts.nchildren() == 0 {
        return short.to_string();
    }

    // For wrapper encodings (dict, sparse, zstd, runend, fsst), surface the inner value encoding.
    match short {
        "dict" => {
            // DictArray children: [codes, values]
            if parts.nchildren() >= 2 {
                let values = describe_serialized_array(&parts.child(1), ctx, depth + 1);
                format!("dict({values})")
            } else {
                "dict".to_string()
            }
        }
        "sparse" => {
            // SparseArray children: [patches_indices, patches_values] or similar
            if parts.nchildren() >= 2 {
                let inner = describe_serialized_array(&parts.child(1), ctx, depth + 1);
                format!("sparse({inner})")
            } else {
                "sparse".to_string()
            }
        }
        "runend" => {
            if parts.nchildren() >= 2 {
                let values = describe_serialized_array(&parts.child(1), ctx, depth + 1);
                format!("runend({values})")
            } else {
                "runend".to_string()
            }
        }
        _ => short.to_string(),
    }
}

fn fmt_bytes_human(n: u64) -> String {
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

async fn run_inspect(data_dir: &Path, all_columns: bool, as_json: bool) -> Result<()> {
    let files = collect_vortex_files(data_dir)?;
    let session = VortexSession::default().with_tokio();

    let mut table_reports = Vec::with_capacity(files.len());
    let mut global_summary: BTreeMap<String, EncodingStats> = BTreeMap::new();

    for (table_name, path) in &files {
        let file_bytes = fs::metadata(path)?.len();
        let vxf = session
            .open_options()
            .open_path(path)
            .await
            .map_err(|e| anyhow::anyhow!("opening {}: {e}", path.display()))?;
        let footer = vxf.footer();
        let segment_lengths: Vec<u64> = footer
            .segment_map()
            .iter()
            .map(|spec| u64::from(spec.length))
            .collect();

        let mut chunks = Vec::new();
        walk_layout_for_chunks(
            footer.layout(),
            &[],
            None,
            None,
            &segment_lengths,
            all_columns,
            &mut chunks,
        )?;

        let seg_source = vxf.segment_source();
        let resolved: Vec<(FlatChunkRef, String)> = stream::iter(chunks)
            .map(|chunk| {
                let seg_source = Arc::clone(&seg_source);
                async move {
                    let parts = if let Some(ref tree) = chunk.array_tree {
                        SerializedArray::from_array_tree(tree.as_ref().to_vec())
                            .map_err(|e| anyhow::anyhow!("array_tree parse error: {e}"))?
                    } else {
                        let buf = seg_source
                            .request(chunk.segment_id)
                            .await
                            .map_err(|e| anyhow::anyhow!("segment fetch error: {e}"))?;
                        SerializedArray::try_from(buf)
                            .map_err(|e| anyhow::anyhow!("segment parse error: {e}"))?
                    };
                    let mut enc = describe_serialized_array(&parts, &chunk.array_ctx, 0);
                    if let Some(ref role) = chunk.layout_role {
                        enc = format!("{role}:{enc}");
                    }
                    Ok::<_, anyhow::Error>((chunk, enc))
                }
            })
            .buffer_unordered(32)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?;

        // Group by column preserving deterministic order
        let mut by_col: BTreeMap<String, (String, bool, BTreeMap<String, EncodingStats>)> =
            BTreeMap::new();
        for (chunk, enc) in resolved {
            let entry = by_col
                .entry(chunk.column)
                .or_insert_with(|| (chunk.dtype, chunk.is_string_or_binary, BTreeMap::new()));
            let st = entry.2.entry(enc.clone()).or_default();
            st.chunks += 1;
            st.rows += chunk.row_count;
            st.bytes += chunk.segment_bytes;

            // Count toward global summary (skip dict_layout[codes] when summarizing string encodings
            // unless all_columns is set, or keep it labeled clearly)
            let g = global_summary.entry(enc).or_default();
            g.chunks += 1;
            g.rows += chunk.row_count;
            g.bytes += chunk.segment_bytes;
        }

        let mut col_reports = Vec::with_capacity(by_col.len());
        for (col, (dtype, is_str, encs)) in by_col {
            let total_bytes: u64 = encs.values().map(|s| s.bytes).sum();
            let total_rows: u64 = encs
                .iter()
                .filter(|(enc, _)| !enc.contains("dict_layout[values]"))
                .map(|(_, s)| s.rows)
                .sum();
            col_reports.push(ColumnEncodingReport {
                column: col,
                dtype,
                is_string_or_binary: is_str,
                total_bytes,
                total_rows,
                encodings: encs,
            });
        }
        // Sort columns by total_bytes descending so largest columns appear first
        col_reports.sort_by(|a, b| b.total_bytes.cmp(&a.total_bytes));

        table_reports.push(TableEncodingReport {
            table: table_name.clone(),
            file_bytes,
            row_count: vxf.row_count(),
            columns: col_reports,
        });
    }

    if as_json {
        let report = InspectReport {
            data_dir: data_dir.display().to_string(),
            tables: table_reports,
            summary_by_encoding: global_summary,
        };
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    let scope = if all_columns {
        "all columns"
    } else {
        "string/binary columns"
    };
    println!(
        "=== Vortex Encodings ({}, {}) ===",
        data_dir.display(),
        scope
    );
    for t in &table_reports {
        if t.columns.is_empty() {
            continue;
        }
        println!(
            "\nTable: {} ({} rows, file {})",
            t.table,
            t.row_count,
            fmt_bytes_human(t.file_bytes)
        );
        println!(
            "{:<28} {:<10} {:>11}  Encodings (by compressed bytes)",
            "Column", "DType", "Bytes"
        );
        println!("{}", "-".repeat(96));
        for col in &t.columns {
            let mut encs: Vec<(&String, &EncodingStats)> = col.encodings.iter().collect();
            encs.sort_by(|a, b| b.1.bytes.cmp(&a.1.bytes));
            let enc_summary: Vec<String> = encs
                .into_iter()
                .map(|(name, st)| {
                    let pct = if col.total_bytes > 0 {
                        (st.bytes as f64 / col.total_bytes as f64) * 100.0
                    } else {
                        0.0
                    };
                    format!("{name} {pct:.1}% ({} ch)", st.chunks)
                })
                .collect();
            println!(
                "{:<28} {:<10} {:>11}  {}",
                col.column,
                col.dtype,
                fmt_bytes_human(col.total_bytes),
                enc_summary.join(", ")
            );
        }
    }

    let grand_bytes: u64 = global_summary.values().map(|s| s.bytes).sum();
    let grand_chunks: usize = global_summary.values().map(|s| s.chunks).sum();
    println!("\n=== Overall Encoding Summary ({scope}) ===");
    println!(
        "{:<34} {:>10} {:>10} {:>12} {:>8}",
        "Encoding", "Chunks", "Chunk %", "Bytes", "Byte %"
    );
    println!("{}", "-".repeat(80));
    let mut sorted_summary: Vec<(&String, &EncodingStats)> = global_summary.iter().collect();
    sorted_summary.sort_by(|a, b| b.1.bytes.cmp(&a.1.bytes));
    for (enc, st) in sorted_summary {
        let bpct = if grand_bytes > 0 {
            (st.bytes as f64 / grand_bytes as f64) * 100.0
        } else {
            0.0
        };
        let cpct = if grand_chunks > 0 {
            (st.chunks as f64 / grand_chunks as f64) * 100.0
        } else {
            0.0
        };
        println!(
            "{:<34} {:>10} {:>9.1}% {:>12} {:>7.1}%",
            enc,
            st.chunks,
            cpct,
            fmt_bytes_human(st.bytes),
            bpct
        );
    }
    println!("{}", "-".repeat(80));
    println!(
        "{:<34} {:>10} {:>10} {:>12}",
        "TOTAL",
        grand_chunks,
        "100.0%",
        fmt_bytes_human(grand_bytes)
    );
    Ok(())
}
