#!/usr/bin/env python3
"""Unified DataFusion columnar format benchmark harness (TPC-H, ClickBench, SearchBench, Blockchain).

Compares:
  - parquet-zstd        (Parquet + Zstd, dictionary enabled)
  - parquet-frse        (Parquet + UNCOMPRESSED, Encoding::FRSE on all string/binary cols)
  - parquet-frse-zstd   (Parquet + Zstd, Encoding::FRSE on all string/binary cols)
  - parquet-frse-hybrid (Parquet + Zstd on non-string cols, UNCOMPRESSED Encoding::FRSE on string/binary cols)
  - vortex              (Local Vortex + scan_v2, FrseScheme excluded)
  - vortex-frse         (Local Vortex + scan_v2, vortex-frse enabled in BtrBlocks)
  - lance               (Lance v15.0)
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import json
import math
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
RESULTS_DIR = ROOT / "results"
QUERIES_DIR = ROOT / "queries"

ALL_FORMATS = [
    "parquet-zstd",
    "parquet-frse",
    "parquet-frse-zstd",
    "parquet-frse-hybrid",
    "vortex",
    "vortex-frse",
    "lance",
]

PV_RUNNER_DIR = ROOT / "runners" / "df-parquet-vortex"
LANCE_RUNNER_DIR = ROOT / "runners" / "df-lance"

CLICKBENCH_URL = "https://datasets.clickhouse.com/hits_compatible/hits.parquet"
SEARCHBENCH_URL = "https://public-pme.s3.eu-west-3.amazonaws.com/text_bench/part_000.parquet"


def runner_bin(fmt: str, profile: str = "release") -> Path:
    if fmt == "lance":
        return LANCE_RUNNER_DIR / "target" / profile / "df-lance"
    return PV_RUNNER_DIR / "target" / profile / "df-parquet-vortex"


_LOG_LOCK = threading.Lock()


def log_status(msg: str) -> None:
    ts = datetime.now().strftime("%H:%M:%S")
    with _LOG_LOCK:
        print(f"[{ts}] {msg}", file=sys.stderr, flush=True)


def fmt_duration(seconds: float) -> str:
    s = int(seconds)
    if s < 60:
        return f"{seconds:.1f}s"
    m, rem = divmod(s, 60)
    if m < 60:
        return f"{m}m{rem:02d}s"
    h, m = divmod(m, 60)
    return f"{h}h{m:02d}m{rem:02d}s"


def dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    total = 0
    for p in path.rglob("*"):
        try:
            if p.is_file():
                total += p.stat().st_size
        except OSError:
            pass
    return total


def run_cmd(
    cmd: list[str],
    cwd: Path | None = None,
    label: str | None = None,
    watch_dir: Path | None = None,
    heartbeat_secs: float = 15.0,
) -> float:
    log_status(f"+ {' '.join(cmd)}")
    t0 = time.monotonic()
    if label is None:
        subprocess.run(cmd, cwd=cwd, check=True)
        return time.monotonic() - t0

    proc = subprocess.Popen(cmd, cwd=cwd)
    next_beat = t0 + heartbeat_secs
    while True:
        ret = proc.poll()
        if ret is not None:
            elapsed = time.monotonic() - t0
            if ret != 0:
                raise subprocess.CalledProcessError(ret, cmd)
            if watch_dir is not None:
                sz = dir_size_bytes(watch_dir)
                log_status(f"[done] {label} finished in {fmt_duration(elapsed)} ({fmt_bytes(sz)})")
            else:
                log_status(f"[done] {label} finished in {fmt_duration(elapsed)}")
            return elapsed
        now = time.monotonic()
        if now >= next_beat:
            elapsed = now - t0
            if watch_dir is not None:
                sz = dir_size_bytes(watch_dir)
                log_status(f"[progress] {label} still running (elapsed {fmt_duration(elapsed)}, output {fmt_bytes(sz)})")
            else:
                log_status(f"[progress] {label} still running (elapsed {fmt_duration(elapsed)})")
            next_beat = now + heartbeat_secs
        time.sleep(0.5)


def parse_formats(raw: str) -> list[str]:
    fmts = [f.strip() for f in raw.split(",") if f.strip()]
    for f in fmts:
        if f not in ALL_FORMATS:
            raise SystemExit(f"Unknown format '{f}'. Valid: {', '.join(ALL_FORMATS)}")
    return fmts


def cmd_build(args: argparse.Namespace) -> None:
    fmts = parse_formats(args.formats)
    if args.profile == "release":
        profile_flag = ["--release"]
    elif args.profile == "profiling":
        profile_flag = ["--profile", "profiling"]
    else:
        profile_flag = []
    targets: list[tuple[str, Path]] = []
    if any(f != "lance" for f in fmts):
        targets.append(("df-parquet-vortex", PV_RUNNER_DIR))
    if "lance" in fmts:
        targets.append(("df-lance", LANCE_RUNNER_DIR))
    t_all = time.monotonic()
    for idx, (name, cwd) in enumerate(targets, 1):
        log_status(f"=== [{idx}/{len(targets)}] Building {name} ({args.profile}) ===")
        run_cmd(["cargo", "build", *profile_flag], cwd=cwd, label=f"build {name}", heartbeat_secs=30.0)
    log_status(f"=== Build complete ({len(targets)} runner(s) in {fmt_duration(time.monotonic() - t_all)}) ===")


def dataset_tag(suite: str, sf: str, rows: int | None = None) -> str:
    if suite == "tpch":
        return f"tpch-sf{sf}"
    if suite == "searchbench":
        n = rows or 100_000_000
        label = f"{n // 1_000_000}m" if n % 1_000_000 == 0 else str(n)
        return f"searchbench-{label}"
    if suite == "blockchain":
        return "blockchain"
    return "clickbench"


def cmd_prepare(args: argparse.Namespace) -> None:
    fmts = parse_formats(args.formats)
    tag = dataset_tag(args.suite, args.sf, getattr(args, "rows", None))
    base = DATA_DIR / tag
    raw_dir = base / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    if args.suite == "tpch":
        expected_raw = raw_dir / "lineitem.parquet"
        if not expected_raw.exists() or args.force:
            tpchgen = shutil.which("tpchgen-cli")
            if not tpchgen:
                raise SystemExit(
                    "tpchgen-cli not found in PATH. Install via: cargo install tpchgen-cli"
                )
            run_cmd(
                [
                    tpchgen,
                    "--scale-factor",
                    str(args.sf),
                    "--format",
                    "parquet",
                    "--output-dir",
                    str(raw_dir),
                ]
            )
        src_path = raw_dir
        binary_as_string = False
    elif args.suite == "searchbench":
        if args.source:
            src_path = Path(args.source).resolve()
        else:
            hits = raw_dir / "hits.parquet"
            if not hits.exists() or args.force:
                slicer = ROOT / "scripts" / "slice_parquet.py"
                run_cmd(
                    [
                        "uv",
                        "run",
                        "--with",
                        "pyarrow",
                        "--with",
                        "requests",
                        "python3",
                        str(slicer),
                        SEARCHBENCH_URL,
                        "--rows",
                        str(args.rows),
                        "--out",
                        str(hits),
                    ]
                )
            src_path = hits
        binary_as_string = False
    elif args.suite == "blockchain":
        if args.source:
            src_path = Path(args.source).resolve()
        else:
            expected = [raw_dir / f"{t}.parquet" for t in ("blocks", "transactions", "logs")]
            if not all(p.exists() for p in expected) or args.force:
                fetcher = ROOT / "scripts" / "fetch_blockchain.py"
                run_cmd(
                    [
                        "uv",
                        "run",
                        "--with",
                        "deltalake",
                        "--with",
                        "boto3",
                        "--with",
                        "pyarrow",
                        "python3",
                        str(fetcher),
                        "--out-dir",
                        str(raw_dir),
                        *(["--force"] if args.force else []),
                    ]
                )
            src_path = raw_dir
        binary_as_string = False
    else:
        if args.source:
            src_path = Path(args.source).resolve()
        else:
            hits = raw_dir / "hits.parquet"
            if not hits.exists() or args.force:
                print(f"Downloading ClickBench hits.parquet (~14 GB) to {hits}...", file=sys.stderr)
                urllib.request.urlretrieve(CLICKBENCH_URL, hits)
            src_path = hits
        binary_as_string = True

    t_all = time.monotonic()
    tasks: list[tuple[int, str, list[str], Path]] = []
    for idx, fmt in enumerate(fmts, 1):
        out_dir = base / fmt
        report_file = base / f"convert-{fmt}.json"
        if out_dir.exists() and report_file.exists() and not args.force:
            log_status(f"[{idx}/{len(fmts)}] [skip] {out_dir} already exists (use --force to reconvert)")
            continue
        if out_dir.exists():
            shutil.rmtree(out_dir)
        bin_path = runner_bin(fmt, args.profile)
        if not bin_path.exists():
            raise SystemExit(f"Runner binary not found: {bin_path}. Run `python3 bench.py build` first.")

        if fmt == "lance":
            cmd = [
                str(bin_path),
                "convert",
                "--input",
                str(src_path),
                "--output",
                str(out_dir),
                "--report",
                str(report_file),
            ]
        else:
            cmd = [
                str(bin_path),
                "convert",
                "--input",
                str(src_path),
                "--output",
                str(out_dir),
                "--format",
                fmt,
                "--report",
                str(report_file),
            ]
        if binary_as_string:
            cmd.append("--binary-as-string")
        tasks.append((idx, fmt, cmd, out_dir))

    if tasks:
        max_workers = args.jobs if args.jobs and args.jobs > 0 else min(len(tasks), max(1, os.cpu_count() or 4))
        max_workers = min(max_workers, len(tasks))
        if max_workers == 1:
            for idx, fmt, cmd, out_dir in tasks:
                log_status(f"=== [{idx}/{len(fmts)}] Preparing {tag} / {fmt} ===")
                run_cmd(cmd, label=f"prepare {tag}/{fmt}", watch_dir=out_dir)
        else:
            log_status(f"=== Preparing {len(tasks)} format(s) for {tag} in parallel (jobs={max_workers}) ===")

            def _run_one(task: tuple[int, str, list[str], Path]) -> str:
                idx, fmt, cmd, out_dir = task
                log_status(f"=== [{idx}/{len(fmts)}] Preparing {tag} / {fmt} ===")
                run_cmd(cmd, label=f"prepare {tag}/{fmt}", watch_dir=out_dir)
                return fmt

            errors: list[tuple[str, Exception]] = []
            with ThreadPoolExecutor(max_workers=max_workers) as pool:
                future_to_fmt = {pool.submit(_run_one, t): t[1] for t in tasks}
                for fut in as_completed(future_to_fmt):
                    fmt = future_to_fmt[fut]
                    try:
                        fut.result()
                    except Exception as exc:
                        errors.append((fmt, exc))
                        log_status(f"[error] prepare {tag}/{fmt} failed: {exc}")
            if errors:
                failed = ", ".join(f for f, _ in errors)
                raise SystemExit(f"Prepare failed for format(s): {failed}")

    log_status(f"=== Prepare {tag} complete in {fmt_duration(time.monotonic() - t_all)} ===")


def cmd_run(args: argparse.Namespace) -> None:
    fmts = parse_formats(args.formats)
    tag = dataset_tag(args.suite, args.sf, getattr(args, "rows", None))
    base = DATA_DIR / tag
    out_dir = Path(args.results_dir) if args.results_dir else (RESULTS_DIR / tag)
    out_dir.mkdir(parents=True, exist_ok=True)
    queries_dir = QUERIES_DIR / args.suite

    t_all = time.monotonic()
    for idx, fmt in enumerate(fmts, 1):
        data_dir = base / fmt
        if not data_dir.exists():
            raise SystemExit(
                f"Prepared data missing for {fmt}: {data_dir}. Run `python3 bench.py prepare {args.suite}` first."
            )
        bin_path = runner_bin(fmt, args.profile)
        if not bin_path.exists():
            raise SystemExit(f"Runner binary not found: {bin_path}. Run `python3 bench.py build` first.")

        log_status(f"=== [{idx}/{len(fmts)}] Benchmarking {tag} / {fmt} (warmup={args.warmup}, iters={args.iterations}) ===")
        out_json = out_dir / f"{fmt}.json"
        if fmt == "lance":
            cmd = [
                str(bin_path),
                "bench",
                "--suite",
                args.suite,
                "--data-dir",
                str(data_dir),
                "--queries-dir",
                str(queries_dir),
                "--warmup",
                str(args.warmup),
                "--iterations",
                str(args.iterations),
                "--output",
                str(out_json),
            ]
        else:
            cmd = [
                str(bin_path),
                "bench",
                "--suite",
                args.suite,
                "--format",
                fmt,
                "--data-dir",
                str(data_dir),
                "--queries-dir",
                str(queries_dir),
                "--warmup",
                str(args.warmup),
                "--iterations",
                str(args.iterations),
                "--output",
                str(out_json),
            ]
        if args.queries:
            cmd.extend(["--queries", args.queries])
        if args.partitions:
            cmd.extend(["--partitions", str(args.partitions)])
        run_cmd(cmd, label=f"bench {tag}/{fmt}")

    log_status(f"=== Benchmark {tag} complete ({len(fmts)} format(s) in {fmt_duration(time.monotonic() - t_all)}) ===")
    print_report(out_dir, fmts)


def fmt_bytes(n: int) -> str:
    val = float(n)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if val < 1024 or unit == "GiB":
            return f"{val:.2f} {unit}" if unit != "B" else f"{n} B"
        val /= 1024.0
    return f"{val:.2f} GiB"


def print_report(results_dir: Path, formats: list[str] | None = None) -> None:
    reports: dict[str, dict] = {}
    order = formats or ALL_FORMATS
    for fmt in order:
        p = results_dir / f"{fmt}.json"
        if p.exists():
            reports[fmt] = json.loads(p.read_text())
    if not reports:
        raise SystemExit(f"No JSON reports found in {results_dir}")

    fmts = list(reports.keys())
    baseline = "parquet-zstd" if "parquet-zstd" in reports else fmts[0]
    base_bytes = reports[baseline]["data_bytes"]

    print(f"\n=== Storage Size ({results_dir.name}) ===")
    print(f"{'Format':<20} {'Size':>12} {'vs ' + baseline:>14}")
    print("-" * 48)
    for fmt in fmts:
        sz = reports[fmt]["data_bytes"]
        ratio = (sz / base_bytes) if base_bytes else 0.0
        print(f"{fmt:<20} {fmt_bytes(sz):>12} {ratio:>13.2f}x")

    all_q = sorted({q["query"] for r in reports.values() for q in r["queries"]})
    by_fmt_q = {
        fmt: {q["query"]: q for q in reports[fmt]["queries"]} for fmt in fmts
    }

    print(f"\n=== Query Median Latency (ms) ===")
    header = f"{'Query':<8}" + "".join(f"{fmt:>18}" for fmt in fmts)
    print(header)
    print("-" * len(header))

    mismatches: list[str] = []
    totals = {fmt: 0.0 for fmt in fmts}
    speedup_logs = {fmt: [] for fmt in fmts}

    for qnum in all_q:
        row = f"Q{qnum:<7}"
        base_entry = by_fmt_q[baseline].get(qnum)
        base_rows = base_entry.get("row_count") if base_entry else None
        base_med = base_entry.get("median_ms") if base_entry else None

        for fmt in fmts:
            entry = by_fmt_q[fmt].get(qnum)
            if not entry:
                row += f"{'-':>18}"
                continue
            if entry.get("error"):
                row += f"{'ERR':>18}"
                continue
            med = entry["median_ms"]
            totals[fmt] += med
            if base_med and med > 0:
                speedup_logs[fmt].append(math.log(base_med / med))
            if base_rows is not None and entry.get("row_count") != base_rows:
                mismatches.append(
                    f"Q{qnum}: {fmt} returned {entry.get('row_count')} rows vs {baseline} {base_rows}"
                )
            row += f"{med:>17.2f}" + " "
        print(row)

    print("-" * len(header))
    tot_row = f"{'TOTAL':<8}" + "".join(f"{totals[f]:>17.2f} " for f in fmts)
    print(tot_row)

    geo_row = f"{'GEOMEAN':<8}"
    for fmt in fmts:
        logs = speedup_logs[fmt]
        if logs:
            geo = math.exp(sum(logs) / len(logs))
            geo_row += f"{geo:>16.2f}x "
        else:
            geo_row += f"{'-':>18}"
    print(geo_row + f"  (speedup vs {baseline})")

    if mismatches:
        print("\nWARNING: Row count mismatches detected:")
        for m in mismatches:
            print(f"  - {m}")
    else:
        print("\nAll query row counts matched across formats.")


def cmd_report(args: argparse.Namespace) -> None:
    fmts = parse_formats(args.formats) if args.formats else None
    print_report(Path(args.results_dir), fmts)


def cmd_inspect(args: argparse.Namespace) -> None:
    fmts = parse_formats(args.formats)
    vortex_fmts = [f for f in fmts if f in ("vortex", "vortex-frse")]
    if not vortex_fmts:
        raise SystemExit("inspect only supports Vortex formats (vortex, vortex-frse)")
    tag = dataset_tag(args.suite, args.sf, getattr(args, "rows", None))
    base = DATA_DIR / tag
    bin_path = runner_bin("vortex-frse", args.profile)
    if not bin_path.exists():
        raise SystemExit(f"Runner binary not found: {bin_path}. Run `python3 bench.py build` first.")
    for fmt in vortex_fmts:
        data_dir = base / fmt
        if not data_dir.exists():
            raise SystemExit(
                f"Prepared data missing for {fmt}: {data_dir}. Run `python3 bench.py prepare {args.suite}` first."
            )
        cmd = [str(bin_path), "inspect", "--data-dir", str(data_dir)]
        if args.all_columns:
            cmd.append("--all-columns")
        if args.json:
            cmd.append("--json")
        subprocess.run(cmd, check=True)
        if len(vortex_fmts) > 1 and not args.json:
            print()


def main() -> None:
    parser = argparse.ArgumentParser(description="Columnar format benchmark harness (DataFusion)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_build = sub.add_parser("build", help="Compile Rust benchmark runners")
    p_build.add_argument("--formats", default=",".join(ALL_FORMATS))
    p_build.add_argument("--profile", choices=["release", "profiling", "debug"], default="release")
    p_build.set_defaults(func=cmd_build)

    p_prep = sub.add_parser("prepare", help="Generate/download dataset and convert to formats")
    p_prep.add_argument("suite", choices=["tpch", "clickbench", "searchbench", "blockchain"])
    p_prep.add_argument("--sf", default="1", help="TPC-H scale factor (default: 1)")
    p_prep.add_argument("--rows", type=int, default=100_000_000, help="SearchBench row count (default: 100000000)")
    p_prep.add_argument("--source", help="Existing raw parquet file or directory (skips download/fetch)")
    p_prep.add_argument("--formats", default=",".join(ALL_FORMATS))
    p_prep.add_argument("--profile", choices=["release", "debug"], default="release")
    p_prep.add_argument(
        "-j",
        "--jobs",
        type=int,
        default=None,
        help="Parallel format conversions (default: min(formats, cpu_count); use 1 for sequential)",
    )
    p_prep.add_argument("--force", action="store_true")
    p_prep.set_defaults(func=cmd_prepare)

    p_run = sub.add_parser("run", help="Run benchmark queries across formats")
    p_run.add_argument("suite", choices=["tpch", "clickbench", "searchbench", "blockchain"])
    p_run.add_argument("--sf", default="1", help="TPC-H scale factor (default: 1)")
    p_run.add_argument("--rows", type=int, default=100_000_000, help="SearchBench row count (default: 100000000)")
    p_run.add_argument("--formats", default=",".join(ALL_FORMATS))
    p_run.add_argument("--queries", help="Comma-separated query IDs (e.g. 1,6,14)")
    p_run.add_argument("--warmup", type=int, default=1)
    p_run.add_argument("--iterations", type=int, default=3)
    p_run.add_argument("--partitions", type=int)
    p_run.add_argument("--profile", choices=["release", "profiling", "debug"], default="release")
    p_run.add_argument("--results-dir")
    p_run.set_defaults(func=cmd_run)

    p_rep = sub.add_parser("report", help="Print comparison table from saved JSON results")
    p_rep.add_argument("results_dir")
    p_rep.add_argument("--formats")
    p_rep.set_defaults(func=cmd_report)

    p_insp = sub.add_parser("inspect", help="Inspect BtrBlocks encodings in Vortex datasets")
    p_insp.add_argument("suite", choices=["tpch", "clickbench", "searchbench", "blockchain"])
    p_insp.add_argument("--sf", default="10", help="TPC-H scale factor (default: 10)")
    p_insp.add_argument("--rows", type=int, default=100_000_000, help="SearchBench row count (default: 100000000)")
    p_insp.add_argument("--formats", default="vortex-frse", help="Comma-separated Vortex formats (default: vortex-frse)")
    p_insp.add_argument("--all-columns", action="store_true", help="Include non-string/binary columns")
    p_insp.add_argument("--json", action="store_true", help="Emit JSON")
    p_insp.add_argument("--profile", choices=["release", "profiling", "debug"], default="release")
    p_insp.set_defaults(func=cmd_inspect)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
