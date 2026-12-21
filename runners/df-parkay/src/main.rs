use std::fs;
use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use arrow::array::RecordBatch;
use bench_common::{
    CommonBenchArgs, Suite, discover_table_entries, resolve_hits_target, run_and_report_suite,
};
use clap::{Parser, Subcommand};
use datafusion::prelude::{SessionConfig, SessionContext};
use parkay_datafusion::{ParkayOptions, ParkayTable};

#[derive(Parser)]
#[command(name = "df-parkay")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run benchmark SQL queries on Parquet dataset(s) using DataFusion + Parkay
    Bench {
        /// Format label recorded in the benchmark report (e.g. parquet-zstd)
        #[arg(long, default_value = "parquet-zstd")]
        format: String,
        /// Enable Parkay filter pushdown & late materialization (default: true)
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        pushdown: bool,
        /// Enable Parkay encoded predicate pushdown (default: true)
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        encoded_pushdown: bool,
        #[command(flatten)]
        common: CommonBenchArgs,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Bench {
            format,
            pushdown,
            encoded_pushdown,
            common,
        } => run_bench(&format, pushdown, encoded_pushdown, common).await,
    }
}

async fn register_parkay(
    ctx: &SessionContext,
    table_name: &str,
    path: &Path,
    options: &ParkayOptions,
) -> Result<()> {
    let abs = fs::canonicalize(path)?;
    let table =
        ParkayTable::try_from_path_with_options(&ctx.state(), &abs, options.clone()).await?;
    ctx.register_table(table_name, Arc::new(table))?;
    Ok(())
}

async fn run_bench(
    format: &str,
    pushdown: bool,
    encoded_pushdown: bool,
    args: CommonBenchArgs,
) -> Result<()> {
    let mut config = SessionConfig::new();
    if let Some(p) = args.partitions {
        config = config.with_target_partitions(p);
    }
    let ctx = SessionContext::new_with_config(config);

    let options = ParkayOptions::new()
        .with_force_view_types(true)
        .with_pushdown_filters(pushdown)
        .with_encoded_pushdown(encoded_pushdown);

    match args.suite {
        Suite::Tpch | Suite::Blockchain => {
            for (name, path) in discover_table_entries(&args.data_dir, "parquet")? {
                register_parkay(&ctx, &name, &path, &options).await?;
            }
        }
        Suite::Clickbench => {
            let target = resolve_hits_target(&args.data_dir, "hits.parquet");
            register_parkay(&ctx, "hits_raw", &target, &options).await?;
            bench_common::register_clickbench_hits_view!(&ctx);
        }
        Suite::Searchbench => {
            let target = resolve_hits_target(&args.data_dir, "hits.parquet");
            register_parkay(&ctx, "hits", &target, &options).await?;
        }
        Suite::Jsonbench => {
            let target = resolve_hits_target(&args.data_dir, "bluesky.parquet");
            register_parkay(&ctx, "bluesky", &target, &options).await?;
            bench_common::register_json_functions!(&ctx);
        }
    }

    run_and_report_suite(format, "datafusion-56+parkay", &args, async |stmt| {
        let df = ctx.sql(stmt).await.map_err(|e| e.to_string())?;
        let batches = df.collect().await.map_err(|e| e.to_string())?;
        Ok(batches.iter().map(RecordBatch::num_rows).sum())
    })
    .await
}
