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
use datafusion::prelude::{SessionConfig, SessionContext};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;
use vortex::VortexSessionDefault;
use vortex::array::serde::SerializedArray;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::array::{ArrayId, Canonical, ExecutionCtx, VTable};
use vortex::encodings::frse::{CodecConfig, Frse, frse_compress};
use vortex::error::{VortexError, VortexResult};
use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::layout::layouts::flat::Flat;
use vortex::layout::{LayoutRef, LayoutStrategy};
use vortex::session::VortexSession;
use vortex_arrow::ArrowSessionExt;
use vortex_btrblocks::schemes::string as btr_string;
use vortex_btrblocks::{
    ArrayAndStats, BtrBlocksCompressorBuilder, CompressorContext, Encoded, Scheme, SchemeExt,
};
use vortex_compressor::scheme::{CompressionEstimate, EstimateVerdict};
use vortex_datafusion::{VortexFormatFactory, VortexTableOptions};

#[derive(Parser)]
#[command(name = "df-vortex-frse")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Convert Parquet file(s) into Vortex (with FRSE enabled in BtrBlocks)
    Convert {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, value_enum, default_value_t = Format::VortexFrse)]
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
        #[arg(long, value_enum, default_value_t = Format::VortexFrse)]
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
        /// Kept for CLI compatibility with df-parquet-vortex
        #[arg(long, default_value_t = true)]
        pushdown: bool,
        /// Enable Vortex projection pushdown (default false)
        #[arg(long, default_value_t = false)]
        projection_pushdown: bool,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Inspect per-column layouts and array encodings of a Vortex file
    Inspect {
        #[arg(long)]
        path: PathBuf,
    },
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Format {
    VortexFrse,
    VortexFrseForced,
}

impl Format {
    fn as_str(self) -> &'static str {
        match self {
            Format::VortexFrse => "vortex-frse",
            Format::VortexFrseForced => "vortex-frse-forced",
        }
    }
}

/// Forces `vortex.frse` on every `Utf8` column without sampling other string schemes.
#[derive(Debug)]
struct ForcedFrseScheme;

impl Scheme for ForcedFrseScheme {
    fn scheme_name(&self) -> &'static str {
        "vortex.string.frse.forced"
    }

    fn matches(&self, canonical: &Canonical) -> bool {
        canonical.dtype().is_utf8()
    }

    fn produced_encodings(&self) -> Vec<ArrayId> {
        vec![Frse.id()]
    }

    fn expected_compression_ratio(
        &self,
        _data: &ArrayAndStats,
        _compress_ctx: CompressorContext,
        _exec_ctx: &mut ExecutionCtx,
    ) -> CompressionEstimate {
        CompressionEstimate::Verdict(EstimateVerdict::AlwaysUse)
    }

    fn encode(
        &self,
        data: &ArrayAndStats,
        _compress_ctx: &CompressorContext,
        _exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<Encoded> {
        Encoded::of_leaf(data.array().clone(), move |input, exec_ctx| {
            frse_compress(&input, CodecConfig::default(), exec_ctx)
        })
    }
}

static FORCED_FRSE_SCHEME: ForcedFrseScheme = ForcedFrseScheme;

fn build_forced_frse_strategy(session: &VortexSession) -> Arc<dyn LayoutStrategy> {
    // Excluding `StringDictScheme` also causes layout-level `DictStrategy` to fall back
    // for all `Utf8` columns (since its probe compressor never produces a `Dict` array
    // for strings), while keeping `DictStrategy` and all numeric/bool/decimal/binary
    // BtrBlocks schemes unchanged.
    let btr_builder = BtrBlocksCompressorBuilder::from_session(session)
        .exclude_schemes([
            btr_string::StringDictScheme.id(),
            btr_string::FSSTScheme.id(),
            btr_string::OnPairScheme::default().id(),
            btr_string::FrseScheme::DEFAULT.id(),
            btr_string::NullDominatedSparseScheme.id(),
        ])
        .with_new_scheme(&FORCED_FRSE_SCHEME);

    WriteStrategyBuilder::from_session(session)
        .with_btrblocks_builder(btr_builder)
        .build()
}

#[derive(Copy, Clone, Debug, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Suite {
    Tpch,
    Clickbench,
    Searchbench,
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
            pushdown: _,
            projection_pushdown,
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
                projection_pushdown,
                output.as_deref(),
            )
            .await
        }
        Commands::Inspect { path } => run_inspect(&path).await,
    }
}

async fn collect_encodings(
    layout: &LayoutRef,
    segment_source: &Arc<dyn vortex::layout::segments::SegmentSource>,
    session: &VortexSession,
    layouts_out: &mut std::collections::BTreeSet<String>,
    encodings_out: &mut std::collections::BTreeSet<String>,
) -> Result<()> {
    let lid = layout.encoding_id().to_string();
    layouts_out.insert(lid.clone());
    if let Some(flat) = layout.as_opt::<Flat>() {
        let segment = segment_source.request(flat.segment_id()).await?;
        let parts = if let Some(tree) = flat.array_tree() {
            SerializedArray::from_flatbuffer_and_segment(tree.clone(), segment)?
        } else {
            SerializedArray::try_from(segment)?
        };
        let row_count = usize::try_from(flat.row_count())?;
        let arr = parts.decode(flat.dtype(), row_count, flat.array_ctx(), session)?;
        encodings_out.insert(arr.encoding_id().to_string());
        return Ok(());
    }
    let children = layout.children()?;
    let child_names: Vec<String> = layout.child_names().map(|n| n.to_string()).collect();
    for (idx, child) in children.iter().enumerate() {
        // Skip zone-map statistics tables so we only report data encodings.
        if lid == "vortex.zoned" && child_names.get(idx).map(String::as_str) == Some("zones") {
            continue;
        }
        Box::pin(collect_encodings(
            child,
            segment_source,
            session,
            layouts_out,
            encodings_out,
        ))
        .await?;
    }
    Ok(())
}

async fn run_inspect(path: &Path) -> Result<()> {
    let session = VortexSession::default();
    let file = session
        .open_options()
        .open_path(path)
        .await
        .map_err(|e| anyhow::anyhow!("open {}: {e}", path.display()))?;
    let root = file.footer().layout().clone();
    let seg_src = file.segment_source();
    println!(
        "File: {} (rows={}, root={})",
        path.display(),
        file.row_count(),
        root.encoding_id()
    );
    let children = root.children()?;
    let names: Vec<String> = root.child_names().map(|n| n.to_string()).collect();
    for (idx, child) in children.iter().enumerate() {
        let name = names.get(idx).map(String::as_str).unwrap_or("?");
        let mut layouts = std::collections::BTreeSet::new();
        let mut encodings = std::collections::BTreeSet::new();
        collect_encodings(child, &seg_src, &session, &mut layouts, &mut encodings).await?;
        println!(
            "  {:<20} dtype={:<12} layouts={:?} encodings={:?}",
            name,
            child.dtype(),
            layouts,
            encodings
        );
    }
    Ok(())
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
    if format == Format::VortexFrseForced {
        write_opts = write_opts.with_strategy(build_forced_frse_strategy(&session));
    }
    write_opts
        .write(&mut out_file, stream)
        .await
        .map_err(|e| anyhow::anyhow!("vortex write error: {e}"))?;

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
        dst.set_extension("vortex");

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

async fn register_vortex_table(ctx: &SessionContext, table_name: &str, path: &Path) -> Result<()> {
    let abs = fs::canonicalize(path)?;
    let location = abs.to_string_lossy();
    let sql =
        format!("CREATE EXTERNAL TABLE \"{table_name}\" STORED AS VORTEX LOCATION '{location}'");
    ctx.sql(&sql).await?.collect().await?;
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
    projection_pushdown: bool,
    output_path: Option<&Path>,
) -> Result<()> {
    let mut config = SessionConfig::new();
    if let Some(p) = partitions {
        config = config.with_target_partitions(p);
    }

    let factory = if projection_pushdown {
        let mut opts = VortexTableOptions::default();
        opts.projection_pushdown = true;
        Arc::new(VortexFormatFactory::new().with_options(opts))
    } else {
        Arc::new(VortexFormatFactory::new())
    };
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
        Suite::Tpch => {
            for entry in fs::read_dir(data_dir)? {
                let path = entry?.path();
                if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("vortex") {
                    let name = path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .context("invalid table filename")?;
                    register_vortex_table(&ctx, name, &path).await?;
                } else if path.is_dir() {
                    let name = path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .context("invalid table dirname")?;
                    register_vortex_table(&ctx, name, &path).await?;
                }
            }
        }
        Suite::Clickbench => {
            let single = data_dir.join("hits.vortex");
            let target = if single.exists() {
                single
            } else {
                data_dir.to_path_buf()
            };
            register_vortex_table(&ctx, "hits_raw", &target).await?;
            let schema = ctx.table("hits_raw").await?.schema().clone();
            let needs_date_cast = schema
                .field_with_unqualified_name("EventDate")
                .map(|f| {
                    matches!(
                        f.data_type(),
                        DataType::UInt16 | DataType::Int16 | DataType::Int32
                    )
                })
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
            let single = data_dir.join("hits.vortex");
            let target = if single.exists() {
                single
            } else {
                data_dir.to_path_buf()
            };
            register_vortex_table(&ctx, "hits", &target).await?;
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
