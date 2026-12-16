use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::RecordBatch;
use arrow::datatypes::DataType;
use bench_common::{
    BenchReport, CommonBenchArgs, HITS_VIEW_DDL, HITS_VIEW_PASSTHROUGH_DDL, Suite, dir_size_bytes,
    run_query_suite, write_json_or_stdout,
};
use datafusion::common::GetExt;
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use vortex_datafusion::{VortexFormatFactory, VortexTableOptions};

use crate::Format;

async fn register_vortex(ctx: &SessionContext, table_name: &str, path: &Path) -> Result<()> {
    let abs = fs::canonicalize(path)?;
    let location = abs.to_string_lossy().replace('\'', "''");
    let escaped_table = table_name.to_lowercase().replace('"', "\"\"");
    let sql = format!(
        "CREATE EXTERNAL TABLE \"{escaped_table}\" STORED AS VORTEX LOCATION '{location}'"
    );
    ctx.sql(&sql).await?.collect().await?;
    Ok(())
}

fn resolve_hits_target(data_dir: &Path) -> PathBuf {
    let single = data_dir.join("hits.vortex");
    if single.exists() {
        single
    } else {
        data_dir.to_path_buf()
    }
}

pub(crate) async fn run(format: Format, args: CommonBenchArgs) -> Result<()> {
    let mut config = SessionConfig::new();
    if let Some(p) = args.partitions {
        config = config.with_target_partitions(p);
    }

    let mut vortex_opts = VortexTableOptions::default();
    vortex_opts.scan_v2 = true;
    let factory = Arc::new(VortexFormatFactory::new().with_options(vortex_opts));
    let mut state_builder = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        );
    if let Some(file_formats) = state_builder.file_formats() {
        file_formats.push(factory.clone() as _);
    }
    let ctx = SessionContext::new_with_state(state_builder.build());

    match args.suite {
        Suite::Tpch | Suite::Blockchain => {
            for entry in fs::read_dir(&args.data_dir)? {
                let path = entry?.path();
                if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("vortex") {
                    let name = path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .context("invalid table filename")?;
                    register_vortex(&ctx, name, &path).await?;
                } else if path.is_dir() {
                    let name = path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .context("invalid table dirname")?;
                    register_vortex(&ctx, name, &path).await?;
                }
            }
        }
        Suite::Clickbench => {
            let target = resolve_hits_target(&args.data_dir);
            register_vortex(&ctx, "hits_raw", &target).await?;
            let schema = ctx.table("hits_raw").await?.schema().clone();
            let needs_date_cast = schema
                .field_with_unqualified_name("EventDate")
                .map(|f| {
                    matches!(
                        f.data_type(),
                        DataType::UInt16 | DataType::Int16 | DataType::Int32
                    )
                })
                .unwrap_or(false);
            let ddl = if needs_date_cast {
                HITS_VIEW_DDL
            } else {
                HITS_VIEW_PASSTHROUGH_DDL
            };
            ctx.sql(ddl).await?.collect().await?;
        }
        Suite::Searchbench => {
            let target = resolve_hits_target(&args.data_dir);
            register_vortex(&ctx, "hits", &target).await?;
        }
    }

    let results = run_query_suite(
        format.as_str(),
        &args.queries_dir,
        args.queries.as_deref(),
        args.warmup,
        args.iterations,
        async |stmt| {
            let df = ctx.sql(stmt).await.map_err(|e| e.to_string())?;
            let batches = df.collect().await.map_err(|e| e.to_string())?;
            Ok(batches.iter().map(RecordBatch::num_rows).sum())
        },
    )
    .await?;

    let report = BenchReport {
        suite: args.suite,
        format: format.as_str().to_string(),
        engine: "datafusion-56".to_string(),
        warmup: args.warmup,
        iterations: args.iterations,
        data_bytes: dir_size_bytes(&args.data_dir)?,
        queries: results,
    };
    write_json_or_stdout(&report, args.output.as_deref())
}
