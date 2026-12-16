use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use bench_common::{ConvertReport, FileStat, collect_parquet_files, write_json_or_stdout};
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

async fn convert_one_file(
    src: &Path,
    dst: &Path,
    format: Format,
    binary_as_string: bool,
) -> Result<()> {
    if let Some(parent) = dst.parent()
        && !parent.as_os_str().is_empty()
    {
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

pub(crate) async fn run(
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
    write_json_or_stdout(&report, report_path)
}
