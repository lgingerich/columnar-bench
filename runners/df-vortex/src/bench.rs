use std::fs;
use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use arrow::array::RecordBatch;
use bench_common::{
    CommonBenchArgs, Suite, discover_table_entries, resolve_hits_target, run_and_report_suite,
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
            for (name, path) in discover_table_entries(&args.data_dir, "vortex")? {
                register_vortex(&ctx, &name, &path).await?;
            }
        }
        Suite::Clickbench => {
            let target = resolve_hits_target(&args.data_dir, "hits.vortex");
            register_vortex(&ctx, "hits_raw", &target).await?;
            bench_common::register_clickbench_hits_view!(&ctx);
        }
        Suite::Searchbench => {
            let target = resolve_hits_target(&args.data_dir, "hits.vortex");
            register_vortex(&ctx, "hits", &target).await?;
        }
        Suite::Jsonbench => {
            let target = resolve_hits_target(&args.data_dir, "bluesky.vortex");
            register_vortex(&ctx, "bluesky", &target).await?;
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
