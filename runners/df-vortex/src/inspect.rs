use std::cmp::Reverse;
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use futures::stream::{self, StreamExt};
use serde::Serialize;
use vortex::VortexSessionDefault;
use vortex::array::serde::SerializedArray;
use vortex::dtype::DType as VortexDType;
use vortex::file::OpenOptionsSessionExt;
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::LayoutRef;
use vortex::layout::layouts::flat::Flat;
use vortex::layout::segments::SegmentId;
use vortex::session::VortexSession;
use vortex::session::registry::ReadContext;

#[derive(Default, Clone, Serialize)]
struct EncodingStats {
    chunks: usize,
    rows: u64,
    bytes: u64,
}

#[derive(Serialize)]
struct ColumnEncodingReport {
    column: String,
    dtype: String,
    is_string_or_binary: bool,
    total_bytes: u64,
    total_rows: u64,
    encodings: BTreeMap<String, EncodingStats>,
}

#[derive(Serialize)]
struct TableEncodingReport {
    table: String,
    file_bytes: u64,
    row_count: u64,
    columns: Vec<ColumnEncodingReport>,
}

#[derive(Serialize)]
struct InspectReport {
    data_dir: String,
    tables: Vec<TableEncodingReport>,
    summary_by_encoding: BTreeMap<String, EncodingStats>,
}

struct FlatChunkRef {
    column: String,
    dtype: String,
    is_string_or_binary: bool,
    layout_role: Option<String>,
    segment_id: SegmentId,
    segment_bytes: u64,
    row_count: u64,
    array_ctx: ReadContext,
    array_tree: Option<vortex::buffer::ByteBuffer>,
}

fn is_vortex_string_or_binary(dt: &VortexDType) -> bool {
    matches!(dt, VortexDType::Utf8(_) | VortexDType::Binary(_))
}

fn collect_vortex_files(input: &Path) -> Result<Vec<(String, PathBuf)>> {
    if input.is_file() {
        let name = input
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("table")
            .to_string();
        return Ok(vec![(name, input.to_path_buf())]);
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(input).with_context(|| format!("reading {}", input.display()))? {
        let path = entry?.path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("vortex") {
            let name = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("table")
                .to_string();
            files.push((name, path));
        } else if path.is_dir() {
            let dir_name = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("table")
                .to_string();
            for sub in fs::read_dir(&path)? {
                let sub_path = sub?.path();
                if sub_path.is_file()
                    && sub_path.extension().and_then(|e| e.to_str()) == Some("vortex")
                {
                    let sub_name = sub_path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .unwrap_or("part");
                    files.push((format!("{dir_name}/{sub_name}"), sub_path));
                }
            }
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    if files.is_empty() {
        bail!("no .vortex files found under {}", input.display());
    }
    Ok(files)
}

fn walk_layout_for_chunks(
    layout: &LayoutRef,
    col_path: &[String],
    col_dtype: Option<&VortexDType>,
    layout_role: Option<&str>,
    segment_lengths: &[u64],
    all_columns: bool,
    out: &mut Vec<FlatChunkRef>,
) -> Result<()> {
    let layout_id = layout.encoding_id().to_string();

    if let Some(flat) = layout.as_opt::<Flat>() {
        let effective_dtype = col_dtype.unwrap_or_else(|| layout.dtype());
        let is_str = is_vortex_string_or_binary(effective_dtype);
        if !all_columns && !is_str {
            return Ok(());
        }
        let seg_id = flat.segment_id();
        let seg_bytes = segment_lengths.get(*seg_id as usize).copied().unwrap_or(0);
        let col_name = if col_path.is_empty() {
            "<root>".to_string()
        } else {
            col_path.join(".")
        };
        out.push(FlatChunkRef {
            column: col_name,
            dtype: effective_dtype.to_string(),
            is_string_or_binary: is_str,
            layout_role: layout_role.map(str::to_string),
            segment_id: seg_id,
            segment_bytes: seg_bytes,
            row_count: layout.row_count(),
            array_ctx: flat.array_ctx().clone(),
            array_tree: flat.array_tree().cloned(),
        });
        return Ok(());
    }

    let children = layout
        .children()
        .map_err(|e| anyhow::anyhow!("layout children error: {e}"))?;
    let child_names: Vec<String> = layout.child_names().map(|n| n.to_string()).collect();

    if layout_id == "vortex.struct" {
        for (child, name) in children.into_iter().zip(child_names) {
            let mut next_path = col_path.to_vec();
            next_path.push(name);
            let next_dtype = if matches!(child.dtype(), VortexDType::Struct(_, _)) {
                None
            } else {
                Some(child.dtype())
            };
            walk_layout_for_chunks(
                &child,
                &next_path,
                next_dtype,
                layout_role,
                segment_lengths,
                all_columns,
                out,
            )?;
        }
    } else if layout_id == "vortex.zoned" || layout_id == "vortex.zoned.v2" {
        // Only inspect the data child (skip zone-map statistics tables).
        for (child, name) in children.into_iter().zip(child_names) {
            if name == "data" {
                walk_layout_for_chunks(
                    &child,
                    col_path,
                    col_dtype,
                    layout_role,
                    segment_lengths,
                    all_columns,
                    out,
                )?;
            }
        }
    } else if layout_id == "vortex.dict" {
        for (child, name) in children.into_iter().zip(child_names) {
            let role = match layout_role {
                Some(prev) => format!("{prev}.dict_layout[{name}]"),
                None => format!("dict_layout[{name}]"),
            };
            walk_layout_for_chunks(
                &child,
                col_path,
                col_dtype,
                Some(&role),
                segment_lengths,
                all_columns,
                out,
            )?;
        }
    } else {
        for child in children {
            walk_layout_for_chunks(
                &child,
                col_path,
                col_dtype,
                layout_role,
                segment_lengths,
                all_columns,
                out,
            )?;
        }
    }
    Ok(())
}

fn short_encoding_name(id: &str) -> &str {
    id.strip_prefix("vortex.")
        .or_else(|| id.strip_prefix("fastlanes."))
        .unwrap_or(id)
}

fn describe_serialized_array(parts: &SerializedArray, ctx: &ReadContext, depth: usize) -> String {
    let enc_str = ctx
        .resolve(parts.encoding_id())
        .map(|id| id.to_string())
        .unwrap_or_else(|| format!("unknown#{}", parts.encoding_id()));
    let short = short_encoding_name(&enc_str);

    if depth >= 2 || parts.nchildren() == 0 {
        return short.to_string();
    }

    // For wrapper encodings (dict, sparse, runend), surface the inner value encoding (child 1).
    match short {
        wrapper @ ("dict" | "sparse" | "runend") if parts.nchildren() >= 2 => {
            let inner = describe_serialized_array(&parts.child(1), ctx, depth + 1);
            format!("{wrapper}({inner})")
        }
        _ => short.to_string(),
    }
}

fn fmt_bytes_human(n: u64) -> String {
    let mut val = n as f64;
    for unit in ["B", "KiB", "MiB", "GiB"] {
        if val < 1024.0 || unit == "GiB" {
            return if unit == "B" {
                format!("{n} B")
            } else {
                format!("{val:.2} {unit}")
            };
        }
        val /= 1024.0;
    }
    format!("{val:.2} GiB")
}

fn print_table_report(
    data_dir: &Path,
    all_columns: bool,
    table_reports: &[TableEncodingReport],
    global_summary: &BTreeMap<String, EncodingStats>,
) {
    let scope = if all_columns {
        "all columns"
    } else {
        "string/binary columns"
    };
    println!(
        "=== Vortex Encodings ({}, {}) ===",
        data_dir.display(),
        scope
    );
    for t in table_reports {
        if t.columns.is_empty() {
            continue;
        }
        println!(
            "\nTable: {} ({} rows, file {})",
            t.table,
            t.row_count,
            fmt_bytes_human(t.file_bytes)
        );
        println!(
            "{:<28} {:<10} {:>11}  Encodings (by compressed bytes)",
            "Column", "DType", "Bytes"
        );
        println!("{}", "-".repeat(96));
        for col in &t.columns {
            let mut encs: Vec<(&String, &EncodingStats)> = col.encodings.iter().collect();
            encs.sort_by_key(|a| Reverse(a.1.bytes));
            let enc_summary: Vec<String> = encs
                .into_iter()
                .map(|(name, st)| {
                    let pct = if col.total_bytes > 0 {
                        (st.bytes as f64 / col.total_bytes as f64) * 100.0
                    } else {
                        0.0
                    };
                    format!("{name} {pct:.1}% ({} ch)", st.chunks)
                })
                .collect();
            println!(
                "{:<28} {:<10} {:>11}  {}",
                col.column,
                col.dtype,
                fmt_bytes_human(col.total_bytes),
                enc_summary.join(", ")
            );
        }
    }

    let grand_bytes: u64 = global_summary.values().map(|s| s.bytes).sum();
    let grand_chunks: usize = global_summary.values().map(|s| s.chunks).sum();
    println!("\n=== Overall Encoding Summary ({scope}) ===");
    println!(
        "{:<34} {:>10} {:>10} {:>12} {:>8}",
        "Encoding", "Chunks", "Chunk %", "Bytes", "Byte %"
    );
    println!("{}", "-".repeat(80));
    let mut sorted_summary: Vec<(&String, &EncodingStats)> = global_summary.iter().collect();
    sorted_summary.sort_by_key(|a| Reverse(a.1.bytes));
    for (enc, st) in sorted_summary {
        let bpct = if grand_bytes > 0 {
            (st.bytes as f64 / grand_bytes as f64) * 100.0
        } else {
            0.0
        };
        let cpct = if grand_chunks > 0 {
            (st.chunks as f64 / grand_chunks as f64) * 100.0
        } else {
            0.0
        };
        println!(
            "{:<34} {:>10} {:>9.1}% {:>12} {:>7.1}%",
            enc,
            st.chunks,
            cpct,
            fmt_bytes_human(st.bytes),
            bpct
        );
    }
    println!("{}", "-".repeat(80));
    println!(
        "{:<34} {:>10} {:>10} {:>12}",
        "TOTAL",
        grand_chunks,
        "100.0%",
        fmt_bytes_human(grand_bytes)
    );
}

pub(crate) async fn run(data_dir: &Path, all_columns: bool, as_json: bool) -> Result<()> {
    let files = collect_vortex_files(data_dir)?;
    let session = VortexSession::default().with_tokio();

    let mut table_reports = Vec::with_capacity(files.len());
    let mut global_summary: BTreeMap<String, EncodingStats> = BTreeMap::new();

    for (table_name, path) in &files {
        let file_bytes = fs::metadata(path)?.len();
        let vxf = session
            .open_options()
            .open_path(path)
            .await
            .map_err(|e| anyhow::anyhow!("opening {}: {e}", path.display()))?;
        let footer = vxf.footer();
        let segment_lengths: Vec<u64> = footer
            .segment_map()
            .iter()
            .map(|spec| u64::from(spec.length))
            .collect();

        let mut chunks = Vec::new();
        walk_layout_for_chunks(
            footer.layout(),
            &[],
            None,
            None,
            &segment_lengths,
            all_columns,
            &mut chunks,
        )?;

        let seg_source = vxf.segment_source();
        let resolved: Vec<(FlatChunkRef, String)> = stream::iter(chunks)
            .map(|chunk| {
                let seg_source = Arc::clone(&seg_source);
                async move {
                    let parts = if let Some(ref tree) = chunk.array_tree {
                        SerializedArray::from_array_tree(tree.as_ref().to_vec())
                            .map_err(|e| anyhow::anyhow!("array_tree parse error: {e}"))?
                    } else {
                        let buf = seg_source
                            .request(chunk.segment_id)
                            .await
                            .map_err(|e| anyhow::anyhow!("segment fetch error: {e}"))?;
                        SerializedArray::try_from(buf)
                            .map_err(|e| anyhow::anyhow!("segment parse error: {e}"))?
                    };
                    let mut enc = describe_serialized_array(&parts, &chunk.array_ctx, 0);
                    if let Some(ref role) = chunk.layout_role {
                        enc = format!("{role}:{enc}");
                    }
                    Ok::<_, anyhow::Error>((chunk, enc))
                }
            })
            .buffer_unordered(32)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?;

        let mut by_col: BTreeMap<String, (String, bool, BTreeMap<String, EncodingStats>)> =
            BTreeMap::new();
        let mut seen_col_segments: BTreeMap<String, HashSet<SegmentId>> = BTreeMap::new();
        let mut seen_global_segments: HashSet<SegmentId> = HashSet::new();
        for (chunk, enc) in resolved {
            let is_dict_values = enc.contains("dict_layout[values]");
            let col_seen = seen_col_segments.entry(chunk.column.clone()).or_default();
            let entry = by_col
                .entry(chunk.column)
                .or_insert_with(|| (chunk.dtype, chunk.is_string_or_binary, BTreeMap::new()));
            let st = entry.2.entry(enc.clone()).or_default();
            st.chunks += 1;
            st.rows += chunk.row_count;
            if col_seen.insert(chunk.segment_id) {
                st.bytes += chunk.segment_bytes;
            }

            let g = global_summary.entry(enc).or_default();
            g.chunks += 1;
            if !is_dict_values {
                g.rows += chunk.row_count;
            }
            if seen_global_segments.insert(chunk.segment_id) {
                g.bytes += chunk.segment_bytes;
            }
        }

        let mut col_reports = Vec::with_capacity(by_col.len());
        for (col, (dtype, is_str, encs)) in by_col {
            let total_bytes: u64 = encs.values().map(|s| s.bytes).sum();
            let total_rows: u64 = encs
                .iter()
                .filter(|(enc, _)| !enc.contains("dict_layout[values]"))
                .map(|(_, s)| s.rows)
                .sum();
            col_reports.push(ColumnEncodingReport {
                column: col,
                dtype,
                is_string_or_binary: is_str,
                total_bytes,
                total_rows,
                encodings: encs,
            });
        }
        col_reports.sort_by_key(|a| Reverse(a.total_bytes));

        table_reports.push(TableEncodingReport {
            table: table_name.clone(),
            file_bytes,
            row_count: vxf.row_count(),
            columns: col_reports,
        });
    }

    if as_json {
        let report = InspectReport {
            data_dir: data_dir.display().to_string(),
            tables: table_reports,
            summary_by_encoding: global_summary,
        };
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    print_table_report(data_dir, all_columns, &table_reports, &global_summary);
    Ok(())
}
