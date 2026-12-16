use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use bench_common::{
    BenchReport, CommonBenchArgs, ConvertReport, FileStat, HITS_VIEW_DDL,
    HITS_VIEW_PASSTHROUGH_DDL, Suite, collect_parquet_files, dir_size_bytes, run_query_suite,
    write_json_or_stdout,
};
use clap::{Parser, Subcommand, ValueEnum};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;

#[derive(Parser)]
#[command(name = "df-parquet")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Convert Parquet file(s) into a target Parquet encoding/compression variant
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
    /// Run benchmark SQL queries on Parquet dataset(s) using DataFusion
    Bench {
        #[arg(long, value_enum)]
        format: Format,
        /// Enable Parquet filter pushdown & reordering (default: true)
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        pushdown: bool,
        /// Enable compressed-domain FRSE predicate pushdown (default: true)
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        encoded_pushdown: bool,
        #[command(flatten)]
        common: CommonBenchArgs,
    },
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum Format {
    #[value(name = "parquet-zstd")]
    Zstd,
    #[value(name = "parquet-frse")]
    Frse,
    #[value(name = "parquet-frse-zstd")]
    FrseZstd,
    #[value(name = "parquet-frse-hybrid")]
    FrseHybrid,
    #[value(name = "parquet-fsst")]
    Fsst,
    #[value(name = "parquet-fsst-hybrid")]
    FsstHybrid,
    #[value(name = "parquet-onpair")]
    OnPair,
    #[value(name = "parquet-onpair-hybrid")]
    OnPairHybrid,
}

impl Format {
    fn as_str(self) -> &'static str {
        match self {
            Format::Zstd => "parquet-zstd",
            Format::Frse => "parquet-frse",
            Format::FrseZstd => "parquet-frse-zstd",
            Format::FrseHybrid => "parquet-frse-hybrid",
            Format::Fsst => "parquet-fsst",
            Format::FsstHybrid => "parquet-fsst-hybrid",
            Format::OnPair => "parquet-onpair",
            Format::OnPairHybrid => "parquet-onpair-hybrid",
        }
    }
}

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
        } => run_convert(&input, &output, format, binary_as_string, report.as_deref()),
        Commands::Bench {
            format,
            pushdown,
            encoded_pushdown,
            common,
        } => run_bench(format, pushdown, encoded_pushdown, common).await,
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
) -> Result<RecordBatch> {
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
    Ok(RecordBatch::try_new(target_schema.clone(), cols)?)
}

fn collect_string_column_paths(field: &Field, prefix: &mut Vec<String>, out: &mut Vec<ColumnPath>) {
    prefix.push(field.name().clone());
    match field.data_type() {
        dt if is_string_or_binary(dt) => {
            out.push(ColumnPath::new(prefix.clone()));
        }
        DataType::Struct(children) => {
            for child in children {
                collect_string_column_paths(child, prefix, out);
            }
        }
        DataType::List(item) | DataType::LargeList(item) => {
            prefix.push("list".to_string());
            collect_string_column_paths(item, prefix, out);
            prefix.pop();
        }
        DataType::Map(entries, _) => {
            collect_string_column_paths(entries, prefix, out);
        }
        _ => {}
    }
    prefix.pop();
}

fn build_parquet_props(format: Format, schema: &Schema) -> WriterProperties {
    let (default_compression, string_encoding, string_uncompressed) = match format {
        Format::Zstd => (Compression::ZSTD(ZstdLevel::default()), None, false),
        Format::Frse => (Compression::UNCOMPRESSED, Some(Encoding::FRSE), false),
        Format::FrseZstd => (
            Compression::ZSTD(ZstdLevel::default()),
            Some(Encoding::FRSE),
            false,
        ),
        Format::FrseHybrid => (
            Compression::ZSTD(ZstdLevel::default()),
            Some(Encoding::FRSE),
            true,
        ),
        Format::Fsst => (Compression::UNCOMPRESSED, Some(Encoding::FSST), false),
        Format::FsstHybrid => (
            Compression::ZSTD(ZstdLevel::default()),
            Some(Encoding::FSST),
            true,
        ),
        Format::OnPair => (Compression::UNCOMPRESSED, Some(Encoding::ONPAIR), false),
        Format::OnPairHybrid => (
            Compression::ZSTD(ZstdLevel::default()),
            Some(Encoding::ONPAIR),
            true,
        ),
    };
    let mut builder = WriterProperties::builder().set_compression(default_compression);
    if let Some(encoding) = string_encoding {
        let mut paths = Vec::new();
        let mut prefix = Vec::new();
        for field in schema.fields() {
            collect_string_column_paths(field, &mut prefix, &mut paths);
        }
        for col in paths {
            if encoding == Encoding::FRSE {
                builder = builder.set_column_dictionary_enabled(col.clone(), false);
            }
            builder = builder.set_column_encoding(col.clone(), encoding);
            if string_uncompressed {
                builder = builder.set_column_compression(col, Compression::UNCOMPRESSED);
            }
        }
    }
    builder.build()
}

fn convert_one_file(src: &Path, dst: &Path, format: Format, binary_as_string: bool) -> Result<()> {
    if let Some(parent) = dst.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let file = File::open(src).with_context(|| format!("opening {}", src.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let target_schema = transform_schema(builder.schema(), binary_as_string);
    let reader = builder.with_batch_size(65_536).build()?;

    let props = build_parquet_props(format, &target_schema);
    let out_file = File::create(dst)?;
    let mut writer = ArrowWriter::try_new(out_file, target_schema.clone(), Some(props))?;
    for batch in reader {
        let batch = transform_batch(batch?, &target_schema, binary_as_string)?;
        writer.write(&batch)?;
    }
    writer.close()?;
    Ok(())
}

fn run_convert(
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
        dst.set_extension("parquet");

        eprintln!(
            "[convert:{}] {} -> {}",
            format.as_str(),
            src.display(),
            dst.display()
        );
        convert_one_file(src, &dst, format, binary_as_string)?;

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
    write_json_or_stdout(&report, report_path)
}

async fn register_parquet(ctx: &SessionContext, table_name: &str, path: &Path) -> Result<()> {
    let abs = fs::canonicalize(path)?;
    ctx.register_parquet(
        table_name,
        abs.to_string_lossy().as_ref(),
        ParquetReadOptions::default(),
    )
    .await?;
    Ok(())
}

fn resolve_hits_target(data_dir: &Path) -> PathBuf {
    let single = data_dir.join("hits.parquet");
    if single.exists() {
        single
    } else {
        data_dir.to_path_buf()
    }
}

async fn run_bench(
    format: Format,
    pushdown: bool,
    encoded_pushdown: bool,
    args: CommonBenchArgs,
) -> Result<()> {
    datafusion_datasource_parquet::set_encoded_pushdown(encoded_pushdown);
    let mut config = SessionConfig::new();
    if let Some(p) = args.partitions {
        config = config.with_target_partitions(p);
    }
    {
        let parquet_opts = &mut config.options_mut().execution.parquet;
        parquet_opts.pushdown_filters = pushdown;
        parquet_opts.reorder_filters = pushdown;
        parquet_opts.schema_force_view_types = true;
    }
    let ctx = SessionContext::new_with_config(config);

    match args.suite {
        Suite::Tpch | Suite::Blockchain => {
            for entry in fs::read_dir(&args.data_dir)? {
                let path = entry?.path();
                if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("parquet") {
                    let name = path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .context("invalid table filename")?;
                    register_parquet(&ctx, name, &path).await?;
                } else if path.is_dir() {
                    let name = path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .context("invalid table dirname")?;
                    register_parquet(&ctx, name, &path).await?;
                }
            }
        }
        Suite::Clickbench => {
            let target = resolve_hits_target(&args.data_dir);
            register_parquet(&ctx, "hits_raw", &target).await?;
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
            let target = resolve_hits_target(&args.data_dir);
            register_parquet(&ctx, "hits", &target).await?;
        }
    }

    let results = run_query_suite(
        format.as_str(),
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
        format: format.as_str().to_string(),
        engine: "datafusion-56".to_string(),
        warmup: args.warmup,
        iterations: args.iterations,
        data_bytes: dir_size_bytes(&args.data_dir)?,
        queries: results,
    };
    write_json_or_stdout(&report, args.output.as_deref())
}
