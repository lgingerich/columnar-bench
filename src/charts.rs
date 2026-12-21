use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use anyhow::Result;

const PALETTE: &[&str] = &[
    "#64748b", // slate (baseline)
    "#0ea5e9", // sky
    "#8b5cf6", // violet
    "#10b981", // emerald
    "#f59e0b", // amber
    "#ef4444", // coral
    "#ec4899", // pink
    "#14b8a6", // teal
];

#[derive(Debug, Clone)]
pub struct ChartDataset {
    pub tag: String,
    pub num_queries: usize,
    pub baseline_id: String,
    pub machine: Option<String>,
    pub variants: Vec<ChartVariantSummary>,
    pub per_query: Vec<ChartQueryPoint>,
}

#[derive(Debug, Clone)]
pub struct ChartVariantSummary {
    pub id: String,
    pub label: String,
    pub size_gib: f64,
    pub size_ratio: f64,
    pub encode_mb_s: Option<f64>,
    pub total_ms: f64,
    pub geomean_ms: f64,
    pub speedup: f64,
}

#[derive(Debug, Clone)]
pub struct ChartQueryPoint {
    pub query: usize,
    pub variant_id: String,
    pub median_ms: f64,
    pub speedup_vs_base: Option<f64>,
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn color_for(idx: usize) -> &'static str {
    PALETTE[idx % PALETTE.len()]
}

fn collect_variant_order(datasets: &[ChartDataset]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for ds in datasets {
        for v in &ds.variants {
            if !out.iter().any(|(id, _)| id == &v.id) {
                out.push((v.id.clone(), v.label.clone()));
            }
        }
    }
    out
}

fn svg_header(width: f64, height: f64) -> String {
    format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" height="{height}" style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #ffffff;">
<style>
  .title {{ font-size: 15px; font-weight: 700; fill: #0f172a; }}
  .panel-title {{ font-size: 13px; font-weight: 600; fill: #0f172a; }}
  .sub {{ font-size: 11px; fill: #475569; }}
  .axis {{ font-size: 10px; fill: #64748b; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
  .lbl {{ font-size: 10.5px; fill: #334155; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
  .val {{ font-size: 10px; fill: #0f172a; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
  .grid {{ stroke: #e2e8f0; stroke-width: 1; }}
  .ref {{ stroke: #94a3b8; stroke-width: 1.2; stroke-dasharray: 4 3; }}
  .panel-bg {{ fill: #f8fafc; stroke: #e2e8f0; stroke-width: 1; rx: 6; }}
  .legend {{ font-size: 11px; fill: #334155; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
</style>
"##
    )
}

fn render_legend(s: &mut String, variants: &[(String, String)], x0: f64, y: f64, max_w: f64) -> f64 {
    let mut x = x0;
    let mut cur_y = y;
    for (idx, (_, label)) in variants.iter().enumerate() {
        let item_w = 18.0 + (label.len() as f64) * 6.8 + 16.0;
        if x + item_w > x0 + max_w && x > x0 {
            x = x0;
            cur_y += 18.0;
        }
        let c = color_for(idx);
        let _ = writeln!(
            s,
            r#"<rect x="{x:.1}" y="{:.1}" width="10" height="10" rx="2" fill="{c}"/>"#,
            cur_y - 9.0
        );
        let _ = writeln!(
            s,
            r#"<text x="{:.1}" y="{cur_y:.1}" class="legend">{}</text>"#,
            x + 14.0,
            xml_escape(label)
        );
        x += item_w;
    }
    cur_y + 14.0
}

fn render_grouped_bars_svg(
    title: &str,
    subtitle: &str,
    datasets: &[ChartDataset],
    variants: &[(String, String)],
    metric: BarMetric,
) -> String {
    let cols = if datasets.len() > 1 { 2 } else { 1 };
    let rows = datasets.len().div_ceil(cols);
    let pad = 20.0;
    let gap = 16.0;
    let panel_w = 430.0;
    let bar_h = 18.0;
    let bar_gap = 7.0;
    let panel_h = 54.0 + (variants.len() as f64) * (bar_h + bar_gap) + 14.0;
    let width = pad * 2.0 + (cols as f64) * panel_w + ((cols - 1) as f64) * gap;

    let mut body = String::new();
    let _ = writeln!(body, r#"<text x="{pad}" y="28" class="title">{}</text>"#, xml_escape(title));
    let _ = writeln!(body, r#"<text x="{pad}" y="45" class="sub">{}</text>"#, xml_escape(subtitle));
    let top_y = render_legend(&mut body, variants, pad, 66.0, width - pad * 2.0) + 6.0;

    let height = top_y + (rows as f64) * panel_h + ((rows.saturating_sub(1)) as f64) * gap + pad;

    for (di, ds) in datasets.iter().enumerate() {
        let col = di % cols;
        let row = di / cols;
        let px = pad + (col as f64) * (panel_w + gap);
        let py = top_y + (row as f64) * (panel_h + gap);

        let _ = writeln!(
            body,
            r#"<rect x="{px:.1}" y="{py:.1}" width="{panel_w:.1}" height="{panel_h:.1}" class="panel-bg"/>"#
        );
        let _ = writeln!(
            body,
            r#"<text x="{:.1}" y="{:.1}" class="panel-title">{} ({} queries)</text>"#,
            px + 14.0,
            py + 22.0,
            xml_escape(&ds.tag),
            ds.num_queries
        );

        let vals: Vec<Option<f64>> = variants
            .iter()
            .map(|(vid, _)| {
                ds.variants.iter().find(|v| &v.id == vid).and_then(|v| match metric {
                    BarMetric::Speedup => Some(v.speedup),
                    BarMetric::SizeRatio => Some(v.size_ratio),
                    BarMetric::EncodeMbS => v.encode_mb_s,
                })
            })
            .collect();
        let max_val = vals
            .iter()
            .flatten()
            .copied()
            .fold(1.0_f64, f64::max)
            * 1.08;

        let max_label_chars = variants.iter().map(|(_, l)| l.chars().count()).max().unwrap_or(18);
        let lbl_w = ((max_label_chars as f64) * 6.5 + 12.0).clamp(136.0, 236.0);
        let val_w = 78.0;
        let track_x = px + 14.0 + lbl_w;
        let track_w = (panel_w - 28.0 - lbl_w - val_w).max(120.0);

        // Reference line at 1.0x for ratio/speedup charts
        if matches!(metric, BarMetric::Speedup | BarMetric::SizeRatio) && max_val > 0.0 {
            let ref_x = track_x + (1.0 / max_val) * track_w;
            let y1 = py + 34.0;
            let y2 = py + panel_h - 12.0;
            let _ = writeln!(
                body,
                r#"<line x1="{ref_x:.1}" y1="{y1:.1}" x2="{ref_x:.1}" y2="{y2:.1}" class="ref"/>"#
            );
        }

        for (vi, (vid, label)) in variants.iter().enumerate() {
            let by = py + 38.0 + (vi as f64) * (bar_h + bar_gap);
            let c = color_for(vi);
            let _ = writeln!(
                body,
                r#"<text x="{:.1}" y="{:.1}" class="lbl">{}</text>"#,
                px + 14.0,
                by + 12.5,
                xml_escape(label)
            );
            let _ = writeln!(
                body,
                r##"<rect x="{track_x:.1}" y="{by:.1}" width="{track_w:.1}" height="{bar_h:.1}" rx="3" fill="#e2e8f0"/>"##
            );
            if let Some(v) = vals[vi] {
                let w = ((v / max_val) * track_w).clamp(2.0, track_w);
                let _ = writeln!(
                    body,
                    r#"<rect x="{track_x:.1}" y="{by:.1}" width="{w:.1}" height="{bar_h:.1}" rx="3" fill="{c}"/>"#
                );
                let vtext = match metric {
                    BarMetric::Speedup => format!("{v:.2}x"),
                    BarMetric::SizeRatio => {
                        let gib = ds
                            .variants
                            .iter()
                            .find(|x| &x.id == vid)
                            .map(|x| x.size_gib)
                            .unwrap_or(0.0);
                        format!("{gib:.2}G ({v:.2}x)")
                    }
                    BarMetric::EncodeMbS => format!("{v:.1} MB/s"),
                };
                let _ = writeln!(
                    body,
                    r#"<text x="{:.1}" y="{:.1}" text-anchor="end" class="val">{}</text>"#,
                    px + panel_w - 12.0,
                    by + 12.5,
                    xml_escape(&vtext)
                );
            } else {
                let _ = writeln!(
                    body,
                    r#"<text x="{:.1}" y="{:.1}" text-anchor="end" class="axis">-</text>"#,
                    px + panel_w - 12.0,
                    by + 12.5
                );
            }
        }
    }

    let mut svg = svg_header(width, height);
    svg.push_str(&body);
    svg.push_str("</svg>\n");
    svg
}

#[derive(Copy, Clone)]
enum BarMetric {
    Speedup,
    SizeRatio,
    EncodeMbS,
}

fn render_pareto_svg(
    title: &str,
    datasets: &[ChartDataset],
    variants: &[(String, String)],
) -> String {
    let cols = if datasets.len() > 1 { 2 } else { 1 };
    let rows = datasets.len().div_ceil(cols);
    let pad = 20.0;
    let gap = 16.0;
    let panel_w = 430.0;
    let panel_h = 250.0;
    let width = pad * 2.0 + (cols as f64) * panel_w + ((cols - 1) as f64) * gap;

    let mut body = String::new();
    let _ = writeln!(
        body,
        r#"<text x="{pad}" y="28" class="title">{} — Storage vs. Query Speedup</text>"#,
        xml_escape(title)
    );
    let _ = writeln!(
        body,
        r#"<text x="{pad}" y="45" class="sub">Top-left is better (smaller storage ratio &amp; higher geomean speedup vs. baseline)</text>"#
    );
    let top_y = render_legend(&mut body, variants, pad, 66.0, width - pad * 2.0) + 6.0;
    let height = top_y + (rows as f64) * panel_h + ((rows.saturating_sub(1)) as f64) * gap + pad;

    for (di, ds) in datasets.iter().enumerate() {
        let col = di % cols;
        let row = di / cols;
        let px = pad + (col as f64) * (panel_w + gap);
        let py = top_y + (row as f64) * (panel_h + gap);

        let _ = writeln!(
            body,
            r#"<rect x="{px:.1}" y="{py:.1}" width="{panel_w:.1}" height="{panel_h:.1}" class="panel-bg"/>"#
        );
        let _ = writeln!(
            body,
            r#"<text x="{:.1}" y="{:.1}" class="panel-title">{}</text>"#,
            px + 14.0,
            py + 22.0,
            xml_escape(&ds.tag)
        );

        let plot_x = px + 46.0;
        let plot_y = py + 34.0;
        let plot_w = panel_w - 64.0;
        let plot_h = panel_h - 68.0;

        let min_x = ds
            .variants
            .iter()
            .map(|v| v.size_ratio)
            .fold(0.8_f64, f64::min)
            * 0.92;
        let max_x = ds
            .variants
            .iter()
            .map(|v| v.size_ratio)
            .fold(1.1_f64, f64::max)
            * 1.08;
        let min_y = ds
            .variants
            .iter()
            .map(|v| v.speedup)
            .fold(0.85_f64, f64::min)
            * 0.92;
        let max_y = ds
            .variants
            .iter()
            .map(|v| v.speedup)
            .fold(1.15_f64, f64::max)
            * 1.08;

        let map_x = |x: f64| plot_x + ((x - min_x) / (max_x - min_x).max(0.01)) * plot_w;
        let map_y = |y: f64| plot_y + plot_h - ((y - min_y) / (max_y - min_y).max(0.01)) * plot_h;

        // Highlight "smaller & faster" quadrant (x <= 1.0, y >= 1.0)
        let rx = map_x(1.0).clamp(plot_x, plot_x + plot_w);
        let ry = map_y(1.0).clamp(plot_y, plot_y + plot_h);
        if rx > plot_x && ry > plot_y {
            let _ = writeln!(
                body,
                r##"<rect x="{plot_x:.1}" y="{plot_y:.1}" width="{:.1}" height="{:.1}" fill="#10b981" fill-opacity="0.08"/>"##,
                rx - plot_x,
                ry - plot_y
            );
        }

        // Plot border & ticks
        let _ = writeln!(
            body,
            r##"<rect x="{plot_x:.1}" y="{plot_y:.1}" width="{plot_w:.1}" height="{plot_h:.1}" fill="none" stroke="#cbd5e1" stroke-width="1"/>"##
        );
        let _ = writeln!(
            body,
            r#"<line x1="{rx:.1}" y1="{plot_y:.1}" x2="{rx:.1}" y2="{:.1}" class="ref"/>"#,
            plot_y + plot_h
        );
        let _ = writeln!(
            body,
            r#"<line x1="{plot_x:.1}" y1="{ry:.1}" x2="{:.1}" y2="{ry:.1}" class="ref"/>"#,
            plot_x + plot_w
        );

        // Axis min/max ticks
        let _ = writeln!(
            body,
            r#"<text x="{plot_x:.1}" y="{:.1}" class="axis">{min_x:.2}x</text>"#,
            plot_y + plot_h + 13.0
        );
        let _ = writeln!(
            body,
            r#"<text x="{:.1}" y="{:.1}" text-anchor="end" class="axis">{max_x:.2}x</text>"#,
            plot_x + plot_w,
            plot_y + plot_h + 13.0
        );
        let _ = writeln!(
            body,
            r#"<text x="{:.1}" y="{:.1}" text-anchor="middle" class="sub">Size vs. baseline (lower = smaller)</text>"#,
            plot_x + plot_w / 2.0,
            plot_y + plot_h + 26.0
        );
        let _ = writeln!(
            body,
            r#"<text x="{:.1}" y="{:.1}" text-anchor="end" class="axis">{max_y:.2}x</text>"#,
            plot_x - 5.0,
            plot_y + 9.0
        );
        let _ = writeln!(
            body,
            r#"<text x="{:.1}" y="{:.1}" text-anchor="end" class="axis">{min_y:.2}x</text>"#,
            plot_x - 5.0,
            plot_y + plot_h
        );

        for v in &ds.variants {
            let vi = variants.iter().position(|(id, _)| id == &v.id).unwrap_or(0);
            let c = color_for(vi);
            let cx = map_x(v.size_ratio);
            let cy = map_y(v.speedup);
            let _ = writeln!(
                body,
                r##"<circle cx="{cx:.1}" cy="{cy:.1}" r="5.5" fill="{c}" stroke="#ffffff" stroke-width="1.5"/>"##
            );
            let anchor = if cx > plot_x + plot_w * 0.68 {
                "end"
            } else {
                "start"
            };
            let dx = if anchor == "end" { -8.0 } else { 8.0 };
            let _ = writeln!(
                body,
                r#"<text x="{:.1}" y="{:.1}" text-anchor="{anchor}" class="val">{}</text>"#,
                cx + dx,
                cy + 3.5,
                xml_escape(&v.label)
            );
        }
    }

    let mut svg = svg_header(width, height);
    svg.push_str(&body);
    svg.push_str("</svg>\n");
    svg
}

fn render_per_query_waterfall_svg(
    ds: &ChartDataset,
    variant_id: &str,
    variant_label: &str,
) -> Option<String> {
    let mut pts: Vec<(usize, f64, f64)> = ds
        .per_query
        .iter()
        .filter(|p| p.variant_id == variant_id)
        .filter_map(|p| p.speedup_vs_base.map(|sp| (p.query, sp, p.median_ms)))
        .collect();
    if pts.is_empty() {
        return None;
    }
    pts.sort_by(|a, b| b.1.total_cmp(&a.1));

    let n = pts.len();
    let pad = 20.0;
    let plot_x = 54.0;
    let plot_y = 58.0;
    let bar_w = (780.0 / n as f64).clamp(6.0, 24.0);
    let gap = (bar_w * 0.22).max(1.5);
    let plot_w = (n as f64) * (bar_w + gap) + 12.0;
    let plot_h = 190.0;
    let width = (plot_x + plot_w + pad).max(460.0);
    let height = plot_y + plot_h + 44.0;

    // Log2 scale centered on 1.0x (log2 = 0)
    let max_abs_log = pts
        .iter()
        .map(|(_, sp, _)| sp.max(0.05).log2().abs())
        .fold(0.5_f64, f64::max)
        * 1.12;
    let zero_y = plot_y + plot_h / 2.0;
    let map_y = |sp: f64| {
        let l = sp.max(0.05).log2().clamp(-max_abs_log, max_abs_log);
        zero_y - (l / max_abs_log) * (plot_h / 2.0)
    };

    let mut body = String::new();
    let _ = writeln!(
        body,
        r#"<text x="{pad}" y="26" class="title">{} — Per-Query Speedup: {} vs {}</text>"#,
        xml_escape(&ds.tag),
        xml_escape(variant_label),
        xml_escape(&ds.baseline_id)
    );
    let faster = pts.iter().filter(|(_, sp, _)| *sp >= 1.0).count();
    let slower = n - faster;
    let _ = writeln!(
        body,
        r#"<text x="{pad}" y="43" class="sub">Sorted fastest → slowest (log2 scale) · {faster} faster, {slower} slower</text>"#
    );

    let _ = writeln!(
        body,
        r##"<rect x="{plot_x:.1}" y="{plot_y:.1}" width="{plot_w:.1}" height="{plot_h:.1}" fill="#f8fafc" stroke="#e2e8f0"/>"##
    );
    let _ = writeln!(
        body,
        r#"<line x1="{plot_x:.1}" y1="{zero_y:.1}" x2="{:.1}" y2="{zero_y:.1}" class="ref"/>"#,
        plot_x + plot_w
    );

    let top_sp = 2.0_f64.powf(max_abs_log);
    let bot_sp = 2.0_f64.powf(-max_abs_log);
    let _ = writeln!(
        body,
        r#"<text x="{:.1}" y="{:.1}" text-anchor="end" class="axis">{top_sp:.2}x</text>"#,
        plot_x - 6.0,
        plot_y + 9.0
    );
    let _ = writeln!(
        body,
        r#"<text x="{:.1}" y="{:.1}" text-anchor="end" class="axis">1.00x</text>"#,
        plot_x - 6.0,
        zero_y + 3.5
    );
    let _ = writeln!(
        body,
        r#"<text x="{:.1}" y="{:.1}" text-anchor="end" class="axis">{bot_sp:.2}x</text>"#,
        plot_x - 6.0,
        plot_y + plot_h
    );

    let label_every = if n > 40 { 3 } else if n > 24 { 2 } else { 1 };
    for (i, (q, sp, med)) in pts.iter().enumerate() {
        let bx = plot_x + 6.0 + (i as f64) * (bar_w + gap);
        let y = map_y(*sp);
        let (ry, rh, fill) = if *sp >= 1.0 {
            (y, (zero_y - y).max(1.0), "#10b981")
        } else {
            (zero_y, (y - zero_y).max(1.0), "#ef4444")
        };
        let _ = writeln!(
            body,
            r#"<rect x="{bx:.1}" y="{ry:.1}" width="{bar_w:.1}" height="{rh:.1}" rx="1.5" fill="{fill}"><title>Q{q}: {sp:.2}x ({med:.2} ms)</title></rect>"#
        );
        if i % label_every == 0 {
            let lx = bx + bar_w / 2.0;
            let ly = plot_y + plot_h + 13.0;
            let _ = writeln!(
                body,
                r#"<text x="{lx:.1}" y="{ly:.1}" text-anchor="middle" class="axis">Q{q}</text>"#
            );
        }
    }

    let mut svg = svg_header(width, height);
    svg.push_str(&body);
    svg.push_str("</svg>\n");
    Some(svg)
}

pub fn write_charts(
    out_dir: &Path,
    title: &str,
    description: &str,
    datasets: &[ChartDataset],
) -> Result<()> {
    if datasets.is_empty() {
        return Ok(());
    }
    let charts_dir = out_dir.join("charts");
    fs::create_dir_all(&charts_dir)?;

    let variants = collect_variant_order(datasets);

    let pareto_svg = render_pareto_svg(title, datasets, &variants);
    let speedup_svg = render_grouped_bars_svg(
        &format!("{title} — Geomean Query Speedup"),
        "Higher is faster (dashed line = 1.00x baseline)",
        datasets,
        &variants,
        BarMetric::Speedup,
    );
    let storage_svg = render_grouped_bars_svg(
        &format!("{title} — Storage Size"),
        "Lower is smaller (dashed line = 1.00x baseline)",
        datasets,
        &variants,
        BarMetric::SizeRatio,
    );
    let encode_svg = render_grouped_bars_svg(
        &format!("{title} — Encode Throughput"),
        "Input MiB/s during format conversion (higher is faster)",
        datasets,
        &variants,
        BarMetric::EncodeMbS,
    );

    fs::write(charts_dir.join("pareto.svg"), &pareto_svg)?;
    fs::write(charts_dir.join("speedup.svg"), &speedup_svg)?;
    fs::write(charts_dir.join("storage.svg"), &storage_svg)?;
    fs::write(charts_dir.join("encode_throughput.svg"), &encode_svg)?;

    // Generate per-query waterfall for the primary FRSE variant (or first non-baseline variant)
    let mut waterfalls: Vec<(String, String)> = Vec::new();
    for ds in datasets {
        let target = ds
            .variants
            .iter()
            .find(|v| v.id == "parquet-frse-hybrid")
            .or_else(|| ds.variants.iter().find(|v| v.id != ds.baseline_id));
        if let Some(tv) = target
            && let Some(wf) = render_per_query_waterfall_svg(ds, &tv.id, &tv.label)
        {
            let fname = format!("per_query_{}.svg", ds.tag);
            fs::write(charts_dir.join(&fname), &wf)?;
            waterfalls.push((fname, wf));
        }
    }

    // Build self-contained report.html
    let mut html = format!(
        r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>{}</title>
<style>
  * {{ box-sizing: border-box; }}
  body {{ margin: 0; padding: 28px 24px 48px; background: #f1f5f9; color: #0f172a; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; }}
  .container {{ max-width: 960px; margin: 0 auto; display: flex; flex-direction: column; gap: 20px; }}
  h1 {{ margin: 0 0 4px; font-size: 22px; }}
  .desc {{ margin: 0; color: #475569; font-size: 14px; }}
  .card {{ background: #ffffff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 16px; box-shadow: 0 1px 2px rgba(15,23,42,0.04); overflow-x: auto; }}
  .card svg {{ max-width: 100%; height: auto; display: block; margin: 0 auto; }}
  h2 {{ margin: 0 0 10px; font-size: 15px; color: #0f172a; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ padding: 6px 10px; border-bottom: 1px solid #e2e8f0; text-align: right; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
  th:first-child, td:first-child {{ text-align: left; }}
  th {{ color: #475569; font-weight: 600; background: #f8fafc; }}
  .best {{ font-weight: 700; color: #047857; }}
</style>
</head>
<body>
<div class="container">
  <div>
    <h1>{}</h1>
    <p class="desc">{}</p>
  </div>
  <div class="card">{pareto_svg}</div>
  <div class="card">{speedup_svg}</div>
  <div class="card">{storage_svg}</div>
  <div class="card">{encode_svg}</div>
"##,
        xml_escape(title),
        xml_escape(title),
        xml_escape(description)
    );

    for (_fname, wf) in &waterfalls {
        let _ = writeln!(html, r#"  <div class="card">{wf}</div>"#);
    }

    // Add summary tables per dataset
    for ds in datasets {
        let min_sz = ds
            .variants
            .iter()
            .map(|v| v.size_gib)
            .fold(f64::INFINITY, f64::min);
        let min_geo = ds
            .variants
            .iter()
            .map(|v| v.geomean_ms)
            .fold(f64::INFINITY, f64::min);
        let machine_html = ds
            .machine
            .as_deref()
            .map(|m| format!(r#"<p class="desc" style="margin:-4px 0 10px;">Machine: {}</p>"#, xml_escape(m)))
            .unwrap_or_default();
        let _ = writeln!(
            html,
            r#"  <div class="card"><h2>{} ({} queries)</h2>{machine_html}<table><thead><tr><th>Variant</th><th>Size (GiB)</th><th>vs Base</th><th>Encode (MB/s)</th><th>Total (ms)</th><th>Geomean (ms)</th><th>Speedup</th></tr></thead><tbody>"#,
            xml_escape(&ds.tag),
            ds.num_queries
        );
        for v in &ds.variants {
            let sz_cls = if (v.size_gib - min_sz).abs() < 1e-6 {
                r#" class="best""#
            } else {
                ""
            };
            let geo_cls = if (v.geomean_ms - min_geo).abs() < 1e-6 {
                r#" class="best""#
            } else {
                ""
            };
            let enc = v
                .encode_mb_s
                .map(|m| format!("{m:.1}"))
                .unwrap_or_else(|| "-".to_string());
            let _ = writeln!(
                html,
                r#"<tr><td>{}</td><td{sz_cls}>{:.2}</td><td>{:.2}x</td><td>{enc}</td><td>{:.2}</td><td{geo_cls}>{:.2}</td><td{geo_cls}>{:.2}x</td></tr>"#,
                xml_escape(&v.label),
                v.size_gib,
                v.size_ratio,
                v.total_ms,
                v.geomean_ms,
                v.speedup
            );
        }
        html.push_str("</tbody></table></div>\n");
    }

    html.push_str("</div>\n</body>\n</html>\n");
    fs::write(out_dir.join("report.html"), html)?;
    Ok(())
}
