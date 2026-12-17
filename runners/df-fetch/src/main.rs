mod blockchain;
mod jsonbench;
mod slice;

use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "df-fetch",
    about = "Dataset acquisition helpers for columnar-bench (Parquet slicing & R2 blockchain fetch)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Stream a row-limited prefix of a local or HTTP(S) Parquet file to a local Parquet file
    SliceParquet {
        /// http(s) URL or local path of the source Parquet file
        source: String,
        /// Number of rows to write
        #[arg(long)]
        rows: Option<usize>,
        /// Output Parquet path
        #[arg(long)]
        out: Option<PathBuf>,
        /// Print the source's total row count and exit
        #[arg(long)]
        count: bool,
    },
    /// Fetch active Delta Lake Parquet files for blocks, transactions, and logs from Cloudflare R2
    FetchBlockchain {
        /// Chain name in R2
        #[arg(long, default_value = "ethereum")]
        chain: String,
        /// Comma-separated block_range partition IDs
        #[arg(long, default_value = "3692,3693")]
        block_ranges: String,
        /// Output directory for blocks/transactions/logs .parquet
        #[arg(long)]
        out_dir: PathBuf,
        /// Parallel S3 download tasks
        #[arg(long, default_value_t = 8)]
        workers: usize,
        /// Overwrite existing output files
        #[arg(long)]
        force: bool,
    },
    /// Stream Bluesky NDJSON (.json.gz) files from ClickHouse's JSONBench dataset into a Parquet file
    FetchJsonbench {
        /// Number of JSON documents (rows) to write (default: 10M)
        #[arg(long, default_value_t = 10_000_000)]
        rows: usize,
        /// Output Parquet path (e.g. data/jsonbench-10m/raw/bluesky.parquet)
        #[arg(long)]
        out: PathBuf,
        /// Base URL hosting file_0001.json.gz .. file_1000.json.gz
        #[arg(long)]
        base_url: Option<String>,
        /// Overwrite existing output file
        #[arg(long)]
        force: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::SliceParquet {
            source,
            rows,
            out,
            count,
        } => slice::run(&source, rows, out.as_deref(), count).await,
        Commands::FetchBlockchain {
            chain,
            block_ranges,
            out_dir,
            workers,
            force,
        } => blockchain::run(&chain, &block_ranges, &out_dir, workers, force).await,
        Commands::FetchJsonbench {
            rows,
            out,
            base_url,
            force,
        } => jsonbench::run(rows, &out, base_url.as_deref(), force).await,
    }
}
