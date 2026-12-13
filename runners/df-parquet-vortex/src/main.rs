mod bench;
mod convert;
mod inspect;

use std::path::PathBuf;

use anyhow::Result;
use bench_common::CommonBenchArgs;
use clap::{Parser, Subcommand, ValueEnum};
use serde::Serialize;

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
    /// Run benchmark SQL queries using DataFusion
    Bench {
        #[arg(long, value_enum)]
        format: Format,
        /// Enable Parquet filter pushdown & reordering (default: true)
        #[arg(long, default_value_t = true)]
        pushdown: bool,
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

#[derive(Copy, Clone, Debug, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Format {
    ParquetZstd,
    ParquetFrse,
    ParquetFrseZstd,
    ParquetFrseHybrid,
    Vortex,
    VortexFrse,
}

impl Format {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Format::ParquetZstd => "parquet-zstd",
            Format::ParquetFrse => "parquet-frse",
            Format::ParquetFrseZstd => "parquet-frse-zstd",
            Format::ParquetFrseHybrid => "parquet-frse-hybrid",
            Format::Vortex => "vortex",
            Format::VortexFrse => "vortex-frse",
        }
    }

    pub(crate) fn is_vortex(self) -> bool {
        matches!(self, Format::Vortex | Format::VortexFrse)
    }

    pub(crate) fn file_ext(self) -> &'static str {
        if self.is_vortex() {
            "vortex"
        } else {
            "parquet"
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
        Commands::Bench {
            format,
            pushdown,
            common,
        } => bench::run(format, pushdown, common).await,
        Commands::Inspect {
            data_dir,
            all_columns,
            json,
        } => inspect::run(&data_dir, all_columns, json).await,
    }
}
