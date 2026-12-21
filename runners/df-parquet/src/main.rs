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

fn is_delta_int_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(1..=18, _)
    )
}

fn is_float_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Float32 | DataType::Float64)
}

bench_common::define_binary_as_string_transforms!();

fn collect_matching_column_paths(
    field: &Field,
    prefix: &mut Vec<String>,
    pred: fn(&DataType) -> bool,
    out: &mut Vec<ColumnPath>,
) {
    prefix.push(field.name().clone());
    match field.data_type() {
        dt if pred(dt) => {
            out.push(ColumnPath::new(prefix.clone()));
        }
        DataType::Struct(children) => {
            for child in children {
                collect_matching_column_paths(child, prefix, pred, out);
            }
        }
        DataType::List(item) | DataType::LargeList(item) => {
            prefix.push("list".to_string());
            collect_matching_column_paths(item, prefix, pred, out);
            prefix.pop();
        }
        DataType::Map(entries, _) => {
            collect_matching_column_paths(entries, prefix, pred, out);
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
    let (default_compression, string_encoding, string_uncompressed, use_delta_numerics) =
        match format {
            Format::Zstd => (Compression::ZSTD(ZstdLevel::default()), None, false, false),
            Format::Frse => (Compression::UNCOMPRESSED, Some(Encoding::FRSE), false, true),
            Format::FrseZstd => (
                Compression::ZSTD(ZstdLevel::default()),
                Some(Encoding::FRSE),
                false,
                false,
            ),
            Format::FrseHybrid => (
                Compression::ZSTD(ZstdLevel::default()),
                Some(Encoding::FRSE),
                true,
                false,
            ),
            Format::Fsst => (Compression::UNCOMPRESSED, Some(Encoding::FSST), false, true),
            Format::FsstHybrid => (
                Compression::ZSTD(ZstdLevel::default()),
                Some(Encoding::FSST),
                true,
                false,
            ),
            Format::OnPair => (
                Compression::UNCOMPRESSED,
                Some(Encoding::ONPAIR),
                false,
                true,
            ),
            Format::OnPairHybrid => (
                Compression::ZSTD(ZstdLevel::default()),
                Some(Encoding::ONPAIR),
                true,
                false,
            ),
        };
    let mut builder = WriterProperties::builder().set_compression(default_compression);
    if let Some(encoding) = string_encoding {
        let mut paths = Vec::new();
        let mut prefix = Vec::new();
        for field in schema.fields() {
            collect_matching_column_paths(field, &mut prefix, is_string_or_binary, &mut paths);
        }
        for col in paths {
            if let Some(dict) = dictionary_override {
                builder = builder.set_column_dictionary_enabled(col.clone(), dict);
            }
            builder = builder.set_column_encoding(col.clone(), encoding);
            if string_uncompressed {
                builder = builder.set_column_compression(col, Compression::UNCOMPRESSED);
            }
        }
    }
    if use_delta_numerics {
        let mut int_paths = Vec::new();
        let mut prefix = Vec::new();
        for field in schema.fields() {
            collect_matching_column_paths(field, &mut prefix, is_delta_int_type, &mut int_paths);
        }
        for col in int_paths {
            if let Some(dict) = dictionary_override {
                builder = builder.set_column_dictionary_enabled(col.clone(), dict);
            }
            builder = builder.set_column_encoding(col, Encoding::DELTA_BINARY_PACKED);
        }
        let mut float_paths = Vec::new();
        let mut prefix = Vec::new();
        for field in schema.fields() {
            collect_matching_column_paths(field, &mut prefix, is_float_type, &mut float_paths);
        }
        for col in float_paths {
            if let Some(dict) = dictionary_override {
                builder = builder.set_column_dictionary_enabled(col.clone(), dict);
            }
            builder = builder.set_column_encoding(col, Encoding::ALP);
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
    let mut config = SessionConfig::new();
    if let Some(p) = args.partitions {
        config = config.with_target_partitions(p);
    }
    {
        let parquet_opts = &mut config.options_mut().execution.parquet;
        parquet_opts.pushdown_filters = pushdown;
        parquet_opts.reorder_filters = pushdown;
        parquet_opts.encoded_pushdown = encoded_pushdown;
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
        DurationMicrosecondArray, FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array,
        Int16Array, Int32Array, Int64Array, StringArray, Time32SecondArray,
        Time64MicrosecondArray, TimestampMicrosecondArray, UInt8Array, UInt16Array, UInt32Array,
        UInt64Array,
    };
    use arrow::datatypes::TimeUnit;
    use std::sync::Arc;

    #[test]
    fn frse_writer_roundtrips_all_column_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("i8", DataType::Int8, true),
            Field::new("i16", DataType::Int16, true),
            Field::new("i32", DataType::Int32, false),
            Field::new("i64", DataType::Int64, false),
            Field::new("u8", DataType::UInt8, true),
            Field::new("u16", DataType::UInt16, true),
            Field::new("u32", DataType::UInt32, false),
            Field::new("u64", DataType::UInt64, false),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("bool", DataType::Boolean, true),
            Field::new("d32", DataType::Date32, true),
            Field::new("d64", DataType::Date64, true),
            Field::new("t32", DataType::Time32(TimeUnit::Second), true),
            Field::new("t64", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("dur", DataType::Duration(TimeUnit::Microsecond), true),
            Field::new("dec15", DataType::Decimal128(15, 2), true),
            Field::new("dec38", DataType::Decimal128(38, 10), true),
            Field::new("str", DataType::Utf8, true),
            Field::new("bin", DataType::Binary, true),
            Field::new("fsb", DataType::FixedSizeBinary(4), true),
        ]));

        // Use enough distinct values to exceed dictionary or exercise fallback encodings
        let n = 512usize;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int8Array::from_iter_values((0..n).map(|i| i as i8))),
                Arc::new(Int16Array::from_iter_values((0..n).map(|i| i as i16))),
                Arc::new(Int32Array::from_iter_values((0..n).map(|i| i as i32))),
                Arc::new(Int64Array::from_iter_values((0..n).map(|i| i as i64 * 100))),
                Arc::new(UInt8Array::from_iter_values((0..n).map(|i| i as u8))),
                Arc::new(UInt16Array::from_iter_values((0..n).map(|i| i as u16))),
                Arc::new(UInt32Array::from_iter_values((0..n).map(|i| i as u32))),
                Arc::new(UInt64Array::from_iter_values((0..n).map(|i| i as u64 * 100))),
                Arc::new(Float32Array::from_iter_values((0..n).map(|i| i as f32 * 0.5))),
                Arc::new(Float64Array::from_iter_values((0..n).map(|i| i as f64 * 0.5))),
                Arc::new(BooleanArray::from_iter((0..n).map(|i| Some(i % 2 == 0)))),
                Arc::new(Date32Array::from_iter_values((0..n).map(|i| 18000 + i as i32))),
                Arc::new(Date64Array::from_iter_values((0..n).map(|i| i as i64 * 86_400_000))),
                Arc::new(Time32SecondArray::from_iter_values((0..n).map(|i| i as i32))),
                Arc::new(Time64MicrosecondArray::from_iter_values((0..n).map(|i| i as i64 * 1000))),
                Arc::new(TimestampMicrosecondArray::from_iter_values((0..n).map(|i| 1_700_000_000_000_000 + i as i64))),
                Arc::new(DurationMicrosecondArray::from_iter_values((0..n).map(|i| i as i64 * 10))),
                Arc::new(
                    Decimal128Array::from_iter_values((0..n).map(|i| i as i128 * 100))
                        .with_precision_and_scale(15, 2)
                        .unwrap(),
                ),
                Arc::new(
                    Decimal128Array::from_iter_values((0..n).map(|i| i as i128 * 1000))
                        .with_precision_and_scale(38, 10)
                        .unwrap(),
                ),
                Arc::new(StringArray::from_iter_values((0..n).map(|i| format!("https://example.com/item/{i}/details")))),
                Arc::new(BinaryArray::from_iter_values((0..n).map(|i| format!("payload-{i}").into_bytes()))),
                Arc::new(
                    FixedSizeBinaryArray::try_from_iter((0..n).map(|i| (i as u32).to_le_bytes()))
                        .unwrap(),
                ),
            ],
        )
        .unwrap();

        let tmp = std::env::temp_dir().join("df_parquet_roundtrip_test.parquet");
        for fmt in [
            Format::Zstd,
            Format::Frse,
            Format::FrseZstd,
            Format::FrseHybrid,
            Format::FsstHybrid,
            Format::OnPairHybrid,
        ] {
            for dict_ov in [None, Some(false)] {
                let props = build_parquet_props(fmt, &schema, dict_ov);
                {
                    let f = File::create(&tmp).unwrap();
                    let mut writer = ArrowWriter::try_new(f, schema.clone(), Some(props))
                        .unwrap_or_else(|e| {
                            panic!(
                                "writer init failed for {} (dict={dict_ov:?}): {e}",
                                fmt.as_str()
                            )
                        });
                    writer.write(&batch).unwrap_or_else(|e| {
                        panic!("write failed for {} (dict={dict_ov:?}): {e}", fmt.as_str())
                    });
                    writer.close().unwrap_or_else(|e| {
                        panic!("close failed for {} (dict={dict_ov:?}): {e}", fmt.as_str())
                    });
                }
                let f = File::open(&tmp).unwrap();
                let builder = ParquetRecordBatchReaderBuilder::try_new(f).unwrap();
                if matches!(fmt, Format::Frse) && dict_ov == Some(false) {
                    let rg = builder.metadata().row_group(0);
                    for c in rg.columns() {
                        let encs: Vec<_> = c.encodings().collect();
                        println!(
                            "  {:8} phys={:?} comp={:?} enc={:?}",
                            c.column_path().string(),
                            c.column_type(),
                            c.compression(),
                            encs
                        );
                        if matches!(c.column_type(), parquet::basic::Type::INT32 | parquet::basic::Type::INT64) {
                            assert!(
                                encs.contains(&Encoding::DELTA_BINARY_PACKED),
                                "expected DELTA_BINARY_PACKED on {}, got {:?}",
                                c.column_path().string(),
                                encs
                            );
                        } else if matches!(c.column_type(), parquet::basic::Type::FLOAT | parquet::basic::Type::DOUBLE) {
                            assert!(
                                encs.contains(&Encoding::ALP),
                                "expected ALP on {}, got {:?}",
                                c.column_path().string(),
                                encs
                            );
                        }
                    }
                }
                let reader = builder.build().unwrap();
                let mut total_rows = 0;
                for b in reader {
                    total_rows += b.unwrap().num_rows();
                }
                assert_eq!(total_rows, n, "row count mismatch for {}", fmt.as_str());
            }
        }
        let _ = fs::remove_file(&tmp);
    }

    #[tokio::test]
    async fn frse_limit_trailing_same_column_predicates_early_stop() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("Timestamp", DataType::Int64, false),
            Field::new("ServiceName", DataType::Utf8, false),
            Field::new("Body", DataType::Utf8, false),
        ]));

        // Single large row group (200k rows) mimicking SearchBench Q78/Q80:
        // ~20% of rows match Body ILIKE '%error%' AND regexp_like(Body, ...),
        // so LIMIT 100 should stop after the first 8192-row batch instead of
        // scanning all 200k rows.
        let n = 200_000usize;
        let ts: Vec<i64> = (0..n as i64).collect();
        let services: Vec<&str> = (0..n)
            .map(|i| match i % 4 {
                0 => "payment",
                1 => "checkout",
                2 => "cart",
                _ => "frontend",
            })
            .collect();
        let bodies: Vec<String> = (0..n)
            .map(|i| {
                if i % 5 == 0 {
                    format!("2025-09-23 request_id={i} error failed to charge order in service")
                } else {
                    format!("2025-09-23 request_id={i} ok processed successfully in service")
                }
            })
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(services)),
                Arc::new(StringArray::from(bodies)),
            ],
        )
        .unwrap();

        let tmp = std::env::temp_dir().join(format!(
            "df_parquet_frse_limit_early_stop_{}.parquet",
            std::process::id()
        ));
        let props = build_parquet_props(Format::Frse, &schema, Some(false));
        {
            let f = File::create(&tmp).unwrap();
            let mut writer = ArrowWriter::try_new(f, schema.clone(), Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let queries = [
            // Q76-style: ServiceName + 4 trailing Body predicates (2 ILIKE + 2 regexp_like) + Timestamp + LIMIT 100
            (
                "q76",
                r#"SELECT "Timestamp", "ServiceName", "Body" FROM hits
                   WHERE "ServiceName" = 'checkout'
                     AND (("Body" ILIKE '%failed%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])failed($|[^a-zA-Z0-9])', 'i'))
                          AND ("Body" ILIKE '%order%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])order($|[^a-zA-Z0-9])', 'i')))
                     AND "Timestamp" BETWEEN 0 AND 199999
                   LIMIT 100"#,
            ),
            // Q78-style: Timestamp range + Body ILIKE + regexp_like(Body) + LIMIT 100
            (
                "q78",
                r#"SELECT "Timestamp", "ServiceName", "Body" FROM hits
                   WHERE ("Body" ILIKE '%error%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])error($|[^a-zA-Z0-9])', 'i'))
                     AND "Timestamp" BETWEEN 0 AND 199999
                   LIMIT 100"#,
            ),
            // Q79-style: Timestamp range + Body ILIKE + phrase regexp_like(Body) + LIMIT 100
            (
                "q79",
                r#"SELECT "Timestamp", "ServiceName", "Body" FROM hits
                   WHERE ("Body" ILIKE '%failed%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])failed([^a-zA-Z0-9]+)to([^a-zA-Z0-9]+)charge([^a-zA-Z0-9]+)order($|[^a-zA-Z0-9])', 'i'))
                     AND "Timestamp" BETWEEN 0 AND 199999
                   LIMIT 100"#,
            ),
            // Q80-style: ServiceName = 'payment' + Body ILIKE + regexp_like(Body) + Timestamp + LIMIT 100
            (
                "q80",
                r#"SELECT "Timestamp", "ServiceName", "Body" FROM hits
                   WHERE "ServiceName" = 'payment'
                     AND ("Body" ILIKE '%charge%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])charge($|[^a-zA-Z0-9])', 'i'))
                     AND "Timestamp" BETWEEN 0 AND 199999
                   LIMIT 100"#,
            ),
            // Q82-style: Timestamp range + Body ILIKE prefix + regexp_like(Body) + LIMIT 100
            (
                "q82",
                r#"SELECT "Timestamp", "ServiceName", "Body" FROM hits
                   WHERE ("Body" ILIKE '%charg%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])charg', 'i'))
                     AND "Timestamp" BETWEEN 0 AND 199999
                   LIMIT 100"#,
            ),
            // Single trailing FRSE predicate + LIMIT 100 (should still keep FRSE pushdown)
            (
                "single_frse_limit",
                r#"SELECT "Timestamp", "ServiceName", "Body" FROM hits
                   WHERE "Body" ILIKE '%error%'
                     AND "Timestamp" BETWEEN 0 AND 199999
                   LIMIT 100"#,
            ),
            // Q70-style: ORDER BY Timestamp DESC LIMIT 100 (no decoder_limit -> keeps FRSE pushdown)
            (
                "q70_order_by",
                r#"SELECT "Timestamp", "ServiceName", "Body" FROM hits
                   WHERE ("Body" ILIKE '%error%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])error($|[^a-zA-Z0-9])', 'i'))
                     AND "Timestamp" BETWEEN 0 AND 199999
                   ORDER BY "Timestamp" DESC
                   LIMIT 100"#,
            ),
        ];

        for (name, sql) in queries {
            let mut results: Vec<Vec<(i64, String, String)>> = Vec::new();
            let mut eval_metrics: Vec<(usize, usize)> = Vec::new();
            let mut elapsed_ms = Vec::new();
            for encoded_pushdown in [false, true] {
                let mut config = SessionConfig::new().with_target_partitions(1);
                {
                    let parquet_opts = &mut config.options_mut().execution.parquet;
                    parquet_opts.pushdown_filters = true;
                    parquet_opts.reorder_filters = true;
                    parquet_opts.encoded_pushdown = encoded_pushdown;
                    parquet_opts.schema_force_view_types = true;
                }
                let ctx = SessionContext::new_with_config(config);
                register_parquet(&ctx, "hits", &tmp).await.unwrap();

                let t0 = std::time::Instant::now();
                let df = ctx.sql(sql).await.unwrap();
                let plan = df.create_physical_plan().await.unwrap();
                let task_ctx = ctx.task_ctx();
                let batches = datafusion::physical_plan::collect(plan.clone(), task_ctx)
                    .await
                    .unwrap();
                elapsed_ms.push(t0.elapsed().as_secs_f64() * 1000.0);

                let mut rows = Vec::with_capacity(100);
                for b in &batches {
                    let ts_col = b
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("Timestamp Int64");
                    let svc_col = b
                        .column(1)
                        .as_any()
                        .downcast_ref::<arrow::array::StringViewArray>()
                        .expect("ServiceName Utf8View");
                    let body_col = b
                        .column(2)
                        .as_any()
                        .downcast_ref::<arrow::array::StringViewArray>()
                        .expect("Body Utf8View");
                    for r in 0..b.num_rows() {
                        rows.push((
                            ts_col.value(r),
                            svc_col.value(r).to_string(),
                            body_col.value(r).to_string(),
                        ));
                    }
                }
                assert_eq!(rows.len(), 100, "query {name} encoded={encoded_pushdown}");

                // Collect (pushdown_rows_pruned, pushdown_rows_matched) from the leaf scan.
                fn scan_pushdown_metrics(
                    p: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
                ) -> (usize, usize) {
                    let (mut pruned, mut matched) = (0, 0);
                    if let Some(m) = p.metrics() {
                        for metric in m.iter() {
                            match metric.value().name() {
                                "pushdown_rows_pruned" => pruned += metric.value().as_usize(),
                                "pushdown_rows_matched" => matched += metric.value().as_usize(),
                                _ => {}
                            }
                        }
                    }
                    for child in p.children() {
                        let (cp, cm) = scan_pushdown_metrics(child);
                        pruned += cp;
                        matched += cm;
                    }
                    (pruned, matched)
                }
                eval_metrics.push(scan_pushdown_metrics(&plan));
                results.push(rows);
            }
            let (off_pruned, off_matched) = eval_metrics[0];
            let (on_pruned, on_matched) = eval_metrics[1];
            let off_total = off_pruned + off_matched;
            let on_total = on_pruned + on_matched;
            println!(
                "  {name:18} OFF: {:6.2}ms ({:6} pruned, {:5} matched) | ON: {:6.2}ms ({:6} pruned, {:5} matched)",
                elapsed_ms[0], off_pruned, off_matched, elapsed_ms[1], on_pruned, on_matched
            );
            assert_eq!(
                results[0], results[1],
                "{name}: output rows differed between encoded_pushdown=false and true"
            );
            // For Q76/Q78/Q79/Q80/Q82, ON must fuse the trailing Body predicates into
            // a FusedPredicate with LIMIT early-stop: `on_pruned > 0` proves Body ILIKE
            // ran inside the fused Arrow batch (rather than scanning all 200k rows in FRSE,
            // which bypasses Arrow pruned counters), and `on_total <= 8192` proves it
            // stopped after 1 batch.
            if matches!(name, "q76" | "q78" | "q79" | "q80" | "q82") {
                assert!(
                    on_pruned > 0 && on_total <= 8192,
                    "{name}: expected trailing Body group to fuse & early-stop in 1 batch \
                     (on_pruned={on_pruned}, on_matched={on_matched}, off_total={off_total})"
                );
            }
            // For single_frse_limit and q70_order_by, FRSE compressed pushdown stays active
            // so fewer rows go through Arrow evaluation than OFF.
            if matches!(name, "single_frse_limit" | "q70_order_by") {
                assert!(
                    on_total < off_total,
                    "{name}: expected FRSE compressed pushdown to stay active (off={off_total}, on={on_total})"
                );
            }
        }

        let _ = fs::remove_file(&tmp);
    }
}
