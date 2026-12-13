use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use bench_common::{ConvertReport, FileStat, collect_parquet_files, write_json_or_stdout};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use vortex::VortexSessionDefault;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::error::VortexError;
use vortex::file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::session::VortexSession;
use vortex_arrow::ArrowSessionExt;
use vortex_btrblocks::schemes::string as btr_string;
use vortex_btrblocks::{BtrBlocksCompressorBuilder, SchemeExt};

use crate::Format;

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

fn transform_schema(schema: &Schema, binary_as_string: bool) -> SchemaRef {
    if !binary_as_string {
        return Arc::new(schema.clone());
    }
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            let dt = match f.data_type() {
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView => DataType::Utf8,
                other => other.clone(),
            };
            Arc::new(Field::new(f.name(), dt, f.is_nullable()).with_metadata(f.metadata().clone()))
        })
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
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (col, field) in batch.columns().iter().zip(target_schema.fields()) {
        if col.data_type() != field.data_type() {
            cols.push(cast(col, field.data_type())?);
        } else {
            cols.push(col.clone());
        }
    }
    Ok(RecordBatch::try_new(target_schema.clone(), cols)?)
}

fn build_parquet_props(format: Format, schema: &Schema) -> WriterProperties {
    let (default_compression, frse_strings, frse_uncompressed) = match format {
        Format::ParquetZstd => (Compression::ZSTD(ZstdLevel::default()), false, false),
        Format::ParquetFrse => (Compression::UNCOMPRESSED, true, false),
        Format::ParquetFrseZstd => (Compression::ZSTD(ZstdLevel::default()), true, false),
        Format::ParquetFrseHybrid => (Compression::ZSTD(ZstdLevel::default()), true, true),
        Format::Vortex | Format::VortexFrse => unreachable!(),
    };
    let mut builder = WriterProperties::builder().set_compression(default_compression);
    if frse_strings {
        for field in schema.fields() {
            if is_string_or_binary(field.data_type()) {
                let col = ColumnPath::from(field.name().as_str());
                builder = builder
                    .set_column_dictionary_enabled(col.clone(), false)
                    .set_column_encoding(col.clone(), Encoding::FRSE);
                if frse_uncompressed {
                    builder = builder.set_column_compression(col, Compression::UNCOMPRESSED);
                }
            }
        }
    }
    builder.build()
}

async fn convert_one_file(
    src: &Path,
    dst: &Path,
    format: Format,
    binary_as_string: bool,
) -> Result<()> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }

    let file = File::open(src).with_context(|| format!("opening {}", src.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let target_schema = transform_schema(builder.schema(), binary_as_string);
    let reader = builder.with_batch_size(65_536).build()?;

    if format.is_vortex() {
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
            _ => unreachable!(),
        }
        write_opts
            .write(&mut out_file, stream)
            .await
            .map_err(|e| anyhow::anyhow!("vortex write error: {e}"))?;
    } else {
        let props = build_parquet_props(format, &target_schema);
        let out_file = File::create(dst)?;
        let mut writer = ArrowWriter::try_new(out_file, target_schema.clone(), Some(props))?;
        for batch in reader {
            let batch = transform_batch(batch?, &target_schema, binary_as_string)?;
            writer.write(&batch)?;
        }
        writer.close()?;
    }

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
        dst.set_extension(format.file_ext());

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
