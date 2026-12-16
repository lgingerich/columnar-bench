use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatchIterator;
use bench_common::{
    BenchReport, CommonBenchArgs, ConvertReport, FileStat, HITS_VIEW_DDL,
    HITS_VIEW_PASSTHROUGH_DDL, Suite, collect_parquet_files, dir_size_bytes, run_query_suite,
    write_json_or_stdout,
};
use clap::{Parser, Subcommand};
use datafusion::prelude::{SessionConfig, SessionContext};
use lance::dataset::{Dataset, WriteMode, WriteParams};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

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
    /// Run benchmark SQL queries on Lance dataset(s) using DataFusion
    Bench(CommonBenchArgs),
}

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
        Commands::Bench(args) => run_bench(args).await,
    }
}

fn transform_field(field: &Field) -> Field {
    Field::new(
        field.name(),
        transform_data_type(field.data_type()),
        field.is_nullable(),
    )
    .with_metadata(field.metadata().clone())
}

fn transform_data_type(dt: &DataType) -> DataType {
    match dt {
        DataType::Binary => DataType::Utf8,
        DataType::LargeBinary => DataType::LargeUtf8,
        DataType::BinaryView => DataType::Utf8View,
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|f| Arc::new(transform_field(f))).collect())
        }
        DataType::List(field) => DataType::List(Arc::new(transform_field(field))),
        DataType::LargeList(field) => DataType::LargeList(Arc::new(transform_field(field))),
        DataType::Map(field, sorted) => DataType::Map(Arc::new(transform_field(field)), *sorted),
        other => other.clone(),
    }
}

fn transform_schema(schema: &Schema, binary_as_string: bool) -> SchemaRef {
    if !binary_as_string {
        return Arc::new(schema.clone());
    }
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| Arc::new(transform_field(f)))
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
    let cast_opts = CastOptions {
        safe: false,
        ..Default::default()
    };
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (col, field) in batch.columns().iter().zip(target_schema.fields()) {
        if col.data_type() != field.data_type() {
            cols.push(cast_with_options(col, field.data_type(), &cast_opts)?);
        } else {
            cols.push(col.clone());
        }
    }
    RecordBatch::try_new(target_schema.clone(), cols)
}

async fn write_parquet_to_lance(src: &Path, dst: &Path, binary_as_string: bool) -> Result<()> {
    if let Some(parent) = dst.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    if dst.exists() {
        fs::remove_dir_all(dst)?;
    }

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
        mode: WriteMode::Overwrite,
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
        let rel = if input.is_dir() {
            src.strip_prefix(input).unwrap_or(src)
        } else {
            Path::new(src.file_name().context("invalid parquet filename")?)
        };
        let mut dst = output.join(rel);
        dst.set_extension("lance");
        let mut rel_lance = rel.to_path_buf();
        rel_lance.set_extension("lance");
        eprintln!("[convert:lance] {} -> {}", src.display(), dst.display());
        write_parquet_to_lance(src, &dst, binary_as_string).await?;

        let in_bytes = fs::metadata(src)?.len();
        let out_bytes = dir_size_bytes(&dst)?;
        total_in += in_bytes;
        total_out += out_bytes;
        stats.push(FileStat {
            name: rel_lance.to_string_lossy().to_string(),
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
    write_json_or_stdout(&report, report_path)
}

async fn run_bench(args: CommonBenchArgs) -> Result<()> {
    let mut config = SessionConfig::new();
    if let Some(p) = args.partitions {
        config = config.with_target_partitions(p);
    }
    let ctx = SessionContext::new_with_config(config);

    match args.suite {
        Suite::Tpch | Suite::Blockchain => {
            for entry in fs::read_dir(&args.data_dir)? {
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
            let ds_path = args.data_dir.join("hits.lance");
            let ds = Dataset::open(ds_path.to_string_lossy().as_ref()).await?;
            ctx.register_table("hits_raw", Arc::new(ds))?;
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
            let ddl = if needs_date_cast {
                HITS_VIEW_DDL
            } else {
                HITS_VIEW_PASSTHROUGH_DDL
            };
            ctx.sql(ddl).await?.collect().await?;
        }
        Suite::Searchbench => {
            let ds_path = args.data_dir.join("hits.lance");
            let ds = Dataset::open(ds_path.to_string_lossy().as_ref()).await?;
            ctx.register_table("hits", Arc::new(ds))?;
        }
    }

    let results = run_query_suite(
        "lance",
        &args.queries_dir,
        args.queries.as_deref(),
        args.warmup,
        args.iterations,
        async |stmt| {
            let df = ctx.sql(stmt).await.map_err(|e| e.to_string())?;
            let batches = df.collect().await.map_err(|e| e.to_string())?;
            Ok(batches.iter().map(RecordBatch::num_rows).sum())
        },
    )
    .await?;

    let report = BenchReport {
        suite: args.suite,
        format: "lance".to_string(),
        engine: "datafusion-55".to_string(),
        warmup: args.warmup,
        iterations: args.iterations,
        data_bytes: dir_size_bytes(&args.data_dir)?,
        queries: results,
    };
    write_json_or_stdout(&report, args.output.as_deref())
}
