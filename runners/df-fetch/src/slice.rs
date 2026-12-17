use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use futures::StreamExt;
use object_store::http::HttpBuilder;
use object_store::path::Path as ObjectPath;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use url::Url;

pub async fn run(source: &str, rows: Option<usize>, out: Option<&Path>, count: bool) -> Result<()> {
    if source.starts_with("http://") || source.starts_with("https://") {
        run_http(source, rows, out, count).await
    } else {
        run_local(Path::new(source), rows, out, count)
    }
}

fn select_row_groups(rg_row_counts: &[i64], limit: usize) -> Vec<usize> {
    let mut selected = Vec::new();
    let mut acc = 0usize;
    for (idx, &n) in rg_row_counts.iter().enumerate() {
        selected.push(idx);
        acc += n.max(0) as usize;
        if acc >= limit {
            break;
        }
    }
    selected
}

fn run_local(source: &Path, rows: Option<usize>, out: Option<&Path>, count: bool) -> Result<()> {
    let file = File::open(source).with_context(|| format!("opening {}", source.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let total = builder.metadata().file_metadata().num_rows() as usize;
    if count {
        println!("{total}");
        return Ok(());
    }
    let (limit, out_path) = validate_slice_args(rows, out, total)?;
    let rg_counts: Vec<i64> = builder
        .metadata()
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .collect();
    let rgs = select_row_groups(&rg_counts, limit);
    let schema = builder.schema().clone();
    let reader = builder.with_row_groups(rgs).with_batch_size(65_536).build()?;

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
            .unwrap_or("slice.parquet")
    ));

    let write_res: Result<usize> = (|| {
        let out_file = File::create(&tmp_path)?;
        let mut writer = ArrowWriter::try_new(out_file, schema, None)?;
        let mut written = 0usize;
        for batch in reader {
            let batch = batch?;
            let remaining = limit.saturating_sub(written);
            if remaining == 0 {
                break;
            }
            let slice = if batch.num_rows() > remaining {
                batch.slice(0, remaining)
            } else {
                batch
            };
            written += slice.num_rows();
            writer.write(&slice)?;
            if written >= limit {
                break;
            }
        }
        writer.close()?;
        Ok(written)
    })();

    match write_res {
        Ok(written) => {
            fs::rename(&tmp_path, out_path)?;
            eprintln!("wrote {written} rows -> {}", out_path.display());
            Ok(())
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}

async fn run_http(source: &str, rows: Option<usize>, out: Option<&Path>, count: bool) -> Result<()> {
    let parsed = Url::parse(source).with_context(|| format!("parsing URL {source}"))?;
    let origin = parsed.origin().ascii_serialization();
    let obj_path = ObjectPath::from(parsed.path().trim_start_matches('/'));
    let store = Arc::new(HttpBuilder::new().with_url(origin).build()?);
    let reader = ParquetObjectReader::new(store, obj_path);
    let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
    let total = builder.metadata().file_metadata().num_rows() as usize;
    if count {
        println!("{total}");
        return Ok(());
    }
    let (limit, out_path) = validate_slice_args(rows, out, total)?;
    let rg_counts: Vec<i64> = builder
        .metadata()
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .collect();
    let rgs = select_row_groups(&rg_counts, limit);
    let schema = builder.schema().clone();
    let mut stream = builder.with_row_groups(rgs).with_batch_size(65_536).build()?;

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
            .unwrap_or("slice.parquet")
    ));

    let write_res: Result<usize> = async {
        let out_file = File::create(&tmp_path)?;
        let mut writer = ArrowWriter::try_new(out_file, schema, None)?;
        let mut written = 0usize;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            let remaining = limit.saturating_sub(written);
            if remaining == 0 {
                break;
            }
            let slice = if batch.num_rows() > remaining {
                batch.slice(0, remaining)
            } else {
                batch
            };
            written += slice.num_rows();
            writer.write(&slice)?;
            if written >= limit {
                break;
            }
        }
        writer.close()?;
        Ok(written)
    }
    .await;

    match write_res {
        Ok(written) => {
            fs::rename(&tmp_path, out_path)?;
            eprintln!("wrote {written} rows -> {}", out_path.display());
            Ok(())
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}

fn validate_slice_args<'a>(
    rows: Option<usize>,
    out: Option<&'a Path>,
    total: usize,
) -> Result<(usize, &'a Path)> {
    let Some(limit) = rows else {
        bail!("--rows is required unless --count is given");
    };
    let Some(out_path) = out else {
        bail!("--out is required unless --count is given");
    };
    if limit == 0 {
        bail!("--rows must be positive, got 0");
    }
    if limit > total {
        bail!("requested {limit} rows but source has only {total}");
    }
    Ok((limit, out_path))
}
