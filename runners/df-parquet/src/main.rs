use std::fs::{self, File};
use std::path::Path;

use anyhow::{Context, Result};
use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema};
use bench_common::{
    CommonBenchArgs, CommonConvertArgs, Suite, discover_table_entries, resolve_hits_target,
    run_and_report_suite, run_convert_pipeline,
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
        #[arg(long, value_enum)]
        format: Format,
        /// Override Parquet RLE_DICTIONARY on string/binary columns
        #[arg(long)]
        dictionary_enabled: Option<bool>,
        #[command(flatten)]
        common: CommonConvertArgs,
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
            format,
            dictionary_enabled,
            common,
        } => run_convert(format, dictionary_enabled, common).await,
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

bench_common::define_binary_as_string_transforms!();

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

fn build_parquet_props(
    format: Format,
    schema: &Schema,
    dictionary_override: Option<bool>,
) -> WriterProperties {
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
            if let Some(dict) = dictionary_override {
                builder = builder.set_column_dictionary_enabled(col.clone(), dict);
            } else if encoding == Encoding::FRSE {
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

fn convert_one_file(
    src: &Path,
    dst: &Path,
    format: Format,
    dictionary_override: Option<bool>,
    binary_as_string: bool,
) -> Result<()> {
    let file = File::open(src).with_context(|| format!("opening {}", src.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let target_schema = transform_schema(builder.schema(), binary_as_string);
    let reader = builder.with_batch_size(65_536).build()?;

    let props = build_parquet_props(format, &target_schema, dictionary_override);
    let out_file = File::create(dst)?;
    let mut writer = ArrowWriter::try_new(out_file, target_schema.clone(), Some(props))?;
    for batch in reader {
        let batch = transform_batch(batch?, &target_schema, binary_as_string)?;
        writer.write(&batch)?;
    }
    writer.close()?;
    Ok(())
}

async fn run_convert(
    format: Format,
    dictionary_override: Option<bool>,
    args: CommonConvertArgs,
) -> Result<()> {
    let binary_as_string = args.binary_as_string;
    run_convert_pipeline(format.as_str(), &args, "parquet", async |src, dst| {
        convert_one_file(src, dst, format, dictionary_override, binary_as_string)
    })
    .await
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
            for (name, path) in discover_table_entries(&args.data_dir, "parquet")? {
                register_parquet(&ctx, &name, &path).await?;
            }
        }
        Suite::Clickbench => {
            let target = resolve_hits_target(&args.data_dir, "hits.parquet");
            register_parquet(&ctx, "hits_raw", &target).await?;
            bench_common::register_clickbench_hits_view!(&ctx);
        }
        Suite::Searchbench => {
            let target = resolve_hits_target(&args.data_dir, "hits.parquet");
            register_parquet(&ctx, "hits", &target).await?;
        }
        Suite::Jsonbench => {
            let target = resolve_hits_target(&args.data_dir, "bluesky.parquet");
            register_parquet(&ctx, "bluesky", &target).await?;
            bench_common::register_json_functions!(&ctx);
        }
    }

    run_and_report_suite(format.as_str(), "datafusion-56", &args, async |stmt| {
        let df = ctx.sql(stmt).await.map_err(|e| e.to_string())?;
        let batches = df.collect().await.map_err(|e| e.to_string())?;
        Ok(batches.iter().map(RecordBatch::num_rows).sum())
    })
    .await
}
