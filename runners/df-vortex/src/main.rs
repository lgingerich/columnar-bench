mod bench;
mod convert;
mod inspect;

use std::path::PathBuf;

use anyhow::Result;
use bench_common::CommonBenchArgs;
use clap::{Parser, Subcommand, ValueEnum};

#[derive(Parser)]
#[command(name = "df-vortex")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Convert Parquet file(s) into Vortex file(s)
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
    /// Run benchmark SQL queries on Vortex dataset(s) using DataFusion
    Bench {
        #[arg(long, value_enum)]
        format: Format,
        #[command(flatten)]
        common: CommonBenchArgs,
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

#[derive(Copy, Clone, Debug, ValueEnum)]
pub(crate) enum Format {
    Vortex,
    VortexFrse,
}

impl Format {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Format::Vortex => "vortex",
            Format::VortexFrse => "vortex-frse",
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
        } => convert::run(&input, &output, format, binary_as_string, report.as_deref()).await,
        Commands::Bench { format, common } => bench::run(format, common).await,
        Commands::Inspect {
            data_dir,
            all_columns,
            json,
        } => inspect::run(&data_dir, all_columns, json).await,
    }
}
