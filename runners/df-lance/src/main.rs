use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::RecordBatch;
use arrow::record_batch::RecordBatchIterator;
use bench_common::{
    CommonBenchArgs, CommonConvertArgs, Suite, run_and_report_suite, run_convert_pipeline,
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
    Convert(CommonConvertArgs),
    /// Run benchmark SQL queries on Lance dataset(s) using DataFusion
    Bench(CommonBenchArgs),
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Convert(args) => run_convert(args).await,
        Commands::Bench(args) => run_bench(args).await,
    }
}

bench_common::define_binary_as_string_transforms!();

async fn write_parquet_to_lance(src: &Path, dst: &Path, binary_as_string: bool) -> Result<()> {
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

async fn run_convert(args: CommonConvertArgs) -> Result<()> {
    let binary_as_string = args.binary_as_string;
    run_convert_pipeline("lance", &args, "lance", async |src, dst| {
        write_parquet_to_lance(src, dst, binary_as_string).await
    })
    .await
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
            bench_common::register_clickbench_hits_view!(&ctx);
        }
        Suite::Searchbench => {
            let ds_path = args.data_dir.join("hits.lance");
            let ds = Dataset::open(ds_path.to_string_lossy().as_ref()).await?;
            ctx.register_table("hits", Arc::new(ds))?;
        }
        Suite::Jsonbench => {
            let ds_path = args.data_dir.join("bluesky.lance");
            let ds = Dataset::open(ds_path.to_string_lossy().as_ref()).await?;
            ctx.register_table("bluesky", Arc::new(ds))?;
            bench_common::register_json_functions!(&ctx);
        }
    }

    run_and_report_suite("lance", "datafusion-55", &args, async |stmt| {
        let df = ctx.sql(stmt).await.map_err(|e| e.to_string())?;
        let batches = df.collect().await.map_err(|e| e.to_string())?;
        Ok(batches.iter().map(RecordBatch::num_rows).sum())
    })
    .await
}
