use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use arrow::array::StringArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flate2::write::MultiGzDecoder;
use futures::StreamExt;
use object_store::ObjectStoreExt;
use object_store::http::HttpBuilder;
use object_store::path::Path as ObjectPath;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use url::Url;

const DEFAULT_BASE_URL: &str = "https://clickhouse-public-datasets.s3.amazonaws.com/bluesky";
const MAX_FILES: usize = 1000;
const BATCH_SIZE: usize = 32_768;
const MAX_ROW_GROUP_ROWS: usize = 131_072;

struct LineSink {
    partial: Vec<u8>,
    lines: Vec<String>,
}

impl LineSink {
    fn new() -> Self {
        Self {
            partial: Vec::with_capacity(4096),
            lines: Vec::with_capacity(BATCH_SIZE),
        }
    }

    fn push_line(&mut self, raw: &[u8]) {
        let trimmed = if raw.ends_with(b"\r") {
            &raw[..raw.len() - 1]
        } else {
            raw
        };
        if !trimmed.is_empty() {
            // Bluesky NDJSON is valid UTF-8; lossy conversion guards against any stray byte.
            let s = match std::str::from_utf8(trimmed) {
                Ok(v) => v.to_owned(),
                Err(_) => String::from_utf8_lossy(trimmed).into_owned(),
            };
            self.lines.push(s);
        }
    }

    fn finish_partial(&mut self) {
        if !self.partial.is_empty() {
            let buf = std::mem::take(&mut self.partial);
            self.push_line(&buf);
        }
    }
}

impl Write for LineSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut start = 0usize;
        for (i, &b) in buf.iter().enumerate() {
            if b == b'\n' {
                if self.partial.is_empty() {
                    self.push_line(&buf[start..i]);
                } else {
                    self.partial.extend_from_slice(&buf[start..i]);
                    let full = std::mem::take(&mut self.partial);
                    self.push_line(&full);
                }
                start = i + 1;
            }
        }
        if start < buf.len() {
            self.partial.extend_from_slice(&buf[start..]);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn flush_batch(
    writer: &mut ArrowWriter<File>,
    schema: &Arc<Schema>,
    lines: &mut Vec<String>,
    remaining: usize,
) -> Result<usize> {
    if lines.is_empty() || remaining == 0 {
        return Ok(0);
    }
    let take = lines.len().min(remaining);
    let col = StringArray::from_iter_values(lines.drain(..take));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(col)])?;
    writer.write(&batch)?;
    Ok(take)
}

pub async fn run(rows: usize, out: &Path, base_url: Option<&str>, force: bool) -> Result<()> {
    if rows == 0 {
        bail!("--rows must be positive, got 0");
    }
    if out.exists() && !force {
        eprintln!("[skip] {} already exists (use --force to overwrite)", out.display());
        return Ok(());
    }
    if let Some(parent) = out.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let base = base_url.unwrap_or(DEFAULT_BASE_URL).trim_end_matches('/');
    let parsed = Url::parse(base).with_context(|| format!("parsing base URL {base}"))?;
    let origin = parsed.origin().ascii_serialization();
    let base_path = parsed.path().trim_matches('/');
    let store = Arc::new(HttpBuilder::new().with_url(&origin).build()?);

    let schema = Arc::new(Schema::new(vec![Field::new("data", DataType::Utf8, false)]));
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_max_row_group_row_count(Some(MAX_ROW_GROUP_ROWS))
        .build();

    let tmp_path = out.with_file_name(format!(
        "{}.tmp",
        out.file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("bluesky.parquet")
    ));

    let write_res: Result<usize> = async {
        let out_file = File::create(&tmp_path)?;
        let mut writer = ArrowWriter::try_new(out_file, schema.clone(), Some(props))?;
        let mut written = 0usize;

        for file_idx in 1..=MAX_FILES {
            if written >= rows {
                break;
            }
            let filename = format!("file_{file_idx:04}.json.gz");
            let full_path = if base_path.is_empty() {
                filename.clone()
            } else {
                format!("{base_path}/{filename}")
            };
            eprintln!(
                "[jsonbench] streaming {origin}/{full_path} ({written}/{rows} rows written)"
            );
            let obj_path = ObjectPath::from(full_path);
            let get_res = store
                .get(&obj_path)
                .await
                .with_context(|| format!("fetching {origin}/{obj_path}"))?;
            let mut stream = get_res.into_stream();
            let mut decoder = MultiGzDecoder::new(LineSink::new());

            while let Some(chunk) = stream.next().await {
                let bytes = chunk.with_context(|| format!("streaming {filename}"))?;
                decoder
                    .write_all(&bytes)
                    .with_context(|| format!("decompressing {filename}"))?;

                while decoder.get_ref().lines.len() >= BATCH_SIZE && written < rows {
                    let rem = rows - written;
                    written += flush_batch(
                        &mut writer,
                        &schema,
                        &mut decoder.get_mut().lines,
                        rem,
                    )?;
                }
                if written >= rows {
                    break;
                }
            }

            if written < rows {
                let mut sink = decoder
                    .finish()
                    .with_context(|| format!("finishing gzip stream for {filename}"))?;
                sink.finish_partial();
                while !sink.lines.is_empty() && written < rows {
                    let rem = rows - written;
                    let chunk_take = rem.min(BATCH_SIZE);
                    written += flush_batch(&mut writer, &schema, &mut sink.lines, chunk_take)?;
                }
            }
        }

        if written < rows {
            bail!("exhausted {MAX_FILES} Bluesky files after writing only {written}/{rows} rows");
        }
        writer.close()?;
        Ok(written)
    }
    .await;

    match write_res {
        Ok(written) => {
            fs::rename(&tmp_path, out)?;
            eprintln!("wrote {written} rows -> {}", out.display());
            Ok(())
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}
