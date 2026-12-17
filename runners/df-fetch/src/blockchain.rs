use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use arrow::array::{Array, ArrayRef, MapArray, RecordBatch, StringArray, StructArray, new_null_array};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{Field, Schema, SchemaRef};
use futures::{StreamExt, TryStreamExt};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde::Deserialize;

const TABLES: &[&str] = &["blocks", "transactions", "logs"];
const BUCKET: &str = "blockchain-data";

#[derive(Deserialize)]
struct LastCheckpoint {
    version: u64,
    parts: Option<u64>,
}

#[derive(Deserialize)]
struct LogAction {
    add: Option<AddAction>,
    remove: Option<RemoveAction>,
}

#[derive(Deserialize)]
struct AddAction {
    path: String,
    #[serde(rename = "partitionValues", default)]
    partition_values: BTreeMap<String, Option<String>>,
}

#[derive(Deserialize)]
struct RemoveAction {
    path: String,
}

pub async fn run(
    chain: &str,
    block_ranges_raw: &str,
    out_dir: &Path,
    workers: usize,
    force: bool,
) -> Result<()> {
    let endpoint = env::var("S3_ENDPOINT")
        .context("Missing required env var S3_ENDPOINT. Run under infisical run.")?;
    let access_key = env::var("S3_ACCESS_KEY_ID")
        .context("Missing required env var S3_ACCESS_KEY_ID. Run under infisical run.")?;
    let secret_key = env::var("S3_SECRET_ACCESS_KEY")
        .context("Missing required env var S3_SECRET_ACCESS_KEY. Run under infisical run.")?;

    let mut block_ranges: BTreeSet<String> = BTreeSet::new();
    for tok in block_ranges_raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let n: i64 = tok
            .parse()
            .with_context(|| format!("invalid block_range integer '{tok}'"))?;
        block_ranges.insert(n.to_string());
    }
    if block_ranges.is_empty() {
        bail!("--block-ranges must contain at least one integer partition ID");
    }

    fs::create_dir_all(out_dir)?;
    let store: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_bucket_name(BUCKET)
            .with_endpoint(endpoint)
            .with_access_key_id(access_key)
            .with_secret_access_key(secret_key)
            .with_region("auto")
            .with_virtual_hosted_style_request(false)
            .build()?,
    );

    for &table in TABLES {
        let out_path = out_dir.join(format!("{table}.parquet"));
        if out_path.exists() && !force {
            eprintln!(
                "[skip]  {} already exists (use --force to overwrite)",
                out_path.display()
            );
            continue;
        }
        fetch_table(
            Arc::clone(&store),
            chain,
            table,
            &block_ranges,
            &out_path,
            workers.max(1),
        )
        .await?;
    }
    Ok(())
}

async fn resolve_active_delta_files(
    store: &Arc<dyn ObjectStore>,
    table_prefix: &str,
    block_ranges: &BTreeSet<String>,
) -> Result<Vec<String>> {
    let log_prefix = format!("{table_prefix}/_delta_log");
    let mut active: BTreeMap<String, Option<String>> = BTreeMap::new();
    let mut checkpoint_version: Option<u64> = None;

    // 1. Load _last_checkpoint if present
    let last_cp_path = ObjectPath::from(format!("{log_prefix}/_last_checkpoint"));
    if let Ok(resp) = store.get(&last_cp_path).await {
        let bytes = resp.bytes().await?;
        let cp: LastCheckpoint = serde_json::from_slice(&bytes)?;
        checkpoint_version = Some(cp.version);
        let cp_files: Vec<String> = match cp.parts {
            Some(parts) if parts > 1 => (1..=parts)
                .map(|p| {
                    format!(
                        "{log_prefix}/{:020}.checkpoint.{p:010}.{parts:010}.parquet",
                        cp.version
                    )
                })
                .collect(),
            _ => vec![format!("{log_prefix}/{:020}.checkpoint.parquet", cp.version)],
        };
        for cp_key in cp_files {
            let data = store.get(&ObjectPath::from(cp_key)).await?.bytes().await?;
            read_checkpoint_adds(data, &mut active)?;
        }
    }

    // 2. Replay JSON commit logs newer than checkpoint_version
    let list_prefix = ObjectPath::from(log_prefix.clone());
    let mut json_logs: Vec<(u64, ObjectPath)> = Vec::new();
    let mut stream = store.list(Some(&list_prefix));
    while let Some(meta) = stream.try_next().await? {
        let fname = meta.location.filename().unwrap_or("");
        if let Some(stem) = fname.strip_suffix(".json")
            && stem.len() == 20
            && let Ok(ver) = stem.parse::<u64>()
            && checkpoint_version.is_none_or(|cp_v| ver > cp_v)
        {
            json_logs.push((ver, meta.location));
        }
    }
    json_logs.sort_by_key(|(v, _)| *v);

    for (_ver, loc) in json_logs {
        let bytes = store.get(&loc).await?.bytes().await?;
        let text = String::from_utf8_lossy(&bytes);
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            let action: LogAction = match serde_json::from_str(line) {
                Ok(a) => a,
                Err(_) => continue,
            };
            if let Some(add) = action.add {
                let br = add.partition_values.get("block_range").cloned().flatten();
                active.insert(add.path, br);
            }
            if let Some(rem) = action.remove {
                active.remove(&rem.path);
            }
        }
    }

    let mut keys: Vec<String> = active
        .into_iter()
        .filter_map(|(rel_path, br)| {
            let matches_br = br.as_deref().is_some_and(|v| block_ranges.contains(v))
                || block_ranges
                    .iter()
                    .any(|b| rel_path.contains(&format!("block_range={b}/")));
            matches_br.then(|| format!("{table_prefix}/{}", rel_path.trim_start_matches('/')))
        })
        .collect();
    keys.sort();
    Ok(keys)
}

fn read_checkpoint_adds(
    bytes: bytes::Bytes,
    active: &mut BTreeMap<String, Option<String>>,
) -> Result<()> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?.build()?;
    for batch in reader {
        let batch = batch?;
        let Some(add_col) = batch.column_by_name("add") else {
            continue;
        };
        let Some(add_struct) = add_col.as_any().downcast_ref::<StructArray>() else {
            continue;
        };
        let Some(path_arr) = add_struct
            .column_by_name("path")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        else {
            continue;
        };
        let part_map = add_struct
            .column_by_name("partitionValues")
            .and_then(|c| c.as_any().downcast_ref::<MapArray>());

        for row in 0..batch.num_rows() {
            if add_struct.is_null(row) || path_arr.is_null(row) {
                continue;
            }
            let path = path_arr.value(row).to_string();
            let mut br_val = None;
            if let Some(pm) = part_map
                && !pm.is_null(row)
            {
                let entries = pm.value(row);
                if let Some(kv) = entries.as_any().downcast_ref::<StructArray>()
                    && let (Some(keys), Some(vals)) = (
                        kv.column(0).as_any().downcast_ref::<StringArray>(),
                        kv.column(1).as_any().downcast_ref::<StringArray>(),
                    )
                {
                    for i in 0..kv.len() {
                        if !keys.is_null(i) && keys.value(i) == "block_range" && !vals.is_null(i) {
                            br_val = Some(vals.value(i).to_string());
                            break;
                        }
                    }
                }
            }
            active.insert(path, br_val);
        }
    }
    Ok(())
}

fn unify_schemas(schemas: &[SchemaRef]) -> Result<SchemaRef> {
    let mut fields: Vec<Field> = Vec::new();
    let mut idx_by_name: BTreeMap<String, usize> = BTreeMap::new();
    for schema in schemas {
        for f in schema.fields() {
            if let Some(&idx) = idx_by_name.get(f.name()) {
                let existing = &fields[idx];
                if existing.data_type() != f.data_type() || existing.is_nullable() != f.is_nullable()
                {
                    let nullable = existing.is_nullable() || f.is_nullable();
                    fields[idx] = Field::new(f.name(), existing.data_type().clone(), nullable);
                }
            } else {
                idx_by_name.insert(f.name().clone(), fields.len());
                fields.push(f.as_ref().clone());
            }
        }
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn align_batch(batch: RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    if batch.schema().as_ref() == target.as_ref() {
        return Ok(batch);
    }
    let cast_opts = CastOptions {
        safe: false,
        ..Default::default()
    };
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        if let Ok(idx) = batch.schema().index_of(field.name()) {
            let col = batch.column(idx);
            if col.data_type() != field.data_type() {
                cols.push(cast_with_options(col, field.data_type(), &cast_opts)?);
            } else {
                cols.push(col.clone());
            }
        } else {
            cols.push(new_null_array(field.data_type(), batch.num_rows()));
        }
    }
    Ok(RecordBatch::try_new(Arc::clone(target), cols)?)
}

fn merge_parquet_files(local_paths: &[PathBuf], out_path: &Path) -> Result<usize> {
    let mut schemas = Vec::with_capacity(local_paths.len());
    for p in local_paths {
        let f = File::open(p)?;
        let b = ParquetRecordBatchReaderBuilder::try_new(f)?;
        schemas.push(b.schema().clone());
    }
    let target_schema = unify_schemas(&schemas)?;

    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let tmp_path = out_path.with_file_name(format!(
        "{}.tmp",
        out_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("merged.parquet")
    ));

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();

    let res: Result<usize> = (|| {
        let out_file = File::create(&tmp_path)?;
        let mut writer = ArrowWriter::try_new(out_file, Arc::clone(&target_schema), Some(props))?;
        let mut total_rows = 0usize;
        for p in local_paths {
            let f = File::open(p)?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(f)?
                .with_batch_size(65_536)
                .build()?;
            for batch in reader {
                let aligned = align_batch(batch?, &target_schema)?;
                total_rows += aligned.num_rows();
                writer.write(&aligned)?;
            }
        }
        writer.close()?;
        Ok(total_rows)
    })();

    match res {
        Ok(total_rows) => {
            fs::rename(&tmp_path, out_path)?;
            Ok(total_rows)
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}

async fn fetch_table(
    store: Arc<dyn ObjectStore>,
    chain: &str,
    table: &str,
    block_ranges: &BTreeSet<String>,
    out_path: &Path,
    workers: usize,
) -> Result<()> {
    let table_prefix = format!("{chain}/{table}");
    let keys = resolve_active_delta_files(&store, &table_prefix, block_ranges).await?;
    if keys.is_empty() {
        bail!(
            "No active parquet files found for {chain}/{table} in block_ranges={block_ranges:?}"
        );
    }
    eprintln!(
        "[fetch] {chain}/{table}: {} active parquet files -> {}",
        keys.len(),
        out_path.display()
    );

    let tmpdir = tempfile::Builder::new()
        .prefix(&format!("fetch-{table}-"))
        .tempdir()?;
    let local_paths: Vec<PathBuf> = (0..keys.len())
        .map(|i| tmpdir.path().join(format!("part_{i:04}.parquet")))
        .collect();

    let downloads = keys.into_iter().zip(local_paths.iter().cloned()).map(|(key, dest)| {
        let store = Arc::clone(&store);
        async move {
            let bytes = store
                .get(&ObjectPath::from(key.as_str()))
                .await
                .with_context(|| format!("downloading {key}"))?
                .bytes()
                .await?;
            fs::write(&dest, &bytes)?;
            Ok::<(), anyhow::Error>(())
        }
    });

    futures::stream::iter(downloads)
        .buffer_unordered(workers)
        .try_collect::<Vec<()>>()
        .await?;

    let total_rows = merge_parquet_files(&local_paths, out_path)?;
    let size_mb = fs::metadata(out_path)?.len() as f64 / (1024.0 * 1024.0);
    eprintln!("[done]  {chain}/{table}: {total_rows} rows, {size_mb:.1} MiB");
    Ok(())
}
