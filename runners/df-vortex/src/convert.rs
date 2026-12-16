use std::fs::File;
use std::path::Path;

use anyhow::{Context, Result};
use bench_common::{CommonConvertArgs, run_convert_pipeline};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use vortex::VortexSessionDefault;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::error::VortexError;
use vortex::file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::session::VortexSession;
use vortex_arrow::ArrowSessionExt;
use vortex_btrblocks::schemes::string as btr_string;
use vortex_btrblocks::{BtrBlocksCompressorBuilder, SchemeExt};

use crate::Format;

bench_common::define_binary_as_string_transforms!();

async fn convert_one_file(
    src: &Path,
    dst: &Path,
    format: Format,
    binary_as_string: bool,
) -> Result<()> {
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
    }
    write_opts
        .write(&mut out_file, stream)
        .await
        .map_err(|e| anyhow::anyhow!("vortex write error: {e}"))?;

    Ok(())
}

pub(crate) async fn run(format: Format, args: CommonConvertArgs) -> Result<()> {
    let binary_as_string = args.binary_as_string;
    run_convert_pipeline(format.as_str(), &args, "vortex", async |src, dst| {
        convert_one_file(src, dst, format, binary_as_string).await
    })
    .await
}
