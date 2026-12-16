#!/usr/bin/env python3
"""Unified DataFusion columnar format benchmark harness (TPC-H, ClickBench, SearchBench, Blockchain).

Compares:
  - parquet-zstd        (Parquet + Zstd, dictionary enabled)
  - parquet-frse        (Parquet + UNCOMPRESSED, Encoding::FRSE on all string/binary cols)
  - parquet-frse-zstd   (Parquet + Zstd, Encoding::FRSE on all string/binary cols)
  - parquet-frse-hybrid   (Parquet + Zstd on non-string cols, UNCOMPRESSED Encoding::FRSE on string/binary cols)
  - parquet-fsst          (Parquet + UNCOMPRESSED, Encoding::FSST on all string/binary cols)
  - parquet-fsst-hybrid   (Parquet + Zstd on non-string cols, UNCOMPRESSED Encoding::FSST on string/binary cols)
  - parquet-onpair        (Parquet + UNCOMPRESSED, Encoding::ONPAIR on all string/binary cols)
  - parquet-onpair-hybrid (Parquet + Zstd on non-string cols, UNCOMPRESSED Encoding::ONPAIR on string/binary cols)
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

SUITES = ("tpch", "clickbench", "searchbench", "blockchain")
TPCH_TABLES = ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier")
PROFILES = ("release", "profiling", "debug")

ALL_FORMATS = [
    "parquet-zstd",
    "parquet-frse",
    "parquet-frse-zstd",
    "parquet-frse-hybrid",
    "parquet-fsst",
    "parquet-fsst-hybrid",
    "parquet-onpair",
    "parquet-onpair-hybrid",
    "vortex",
    "vortex-frse",
    "lance",
]

VORTEX_FORMATS = ("vortex", "vortex-frse")

PARQUET_RUNNER_DIR = ROOT / "runners" / "df-parquet"
VORTEX_RUNNER_DIR = ROOT / "runners" / "df-vortex"
LANCE_RUNNER_DIR = ROOT / "runners" / "df-lance"

CLICKBENCH_URL = "https://datasets.clickhouse.com/hits_compatible/hits.parquet"
SEARCHBENCH_URL = "https://public-pme.s3.eu-west-3.amazonaws.com/text_bench/part_000.parquet"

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


def fmt_bytes(n: int) -> str:
    val = float(n)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if val < 1024 or unit == "GiB":
            return f"{val:.2f} {unit}" if unit != "B" else f"{n} B"
        val /= 1024.0
    return f"{val:.2f} GiB"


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


def runner_spec(fmt: str) -> tuple[str, Path]:
    if fmt == "lance":
        return "df-lance", LANCE_RUNNER_DIR
    if fmt in VORTEX_FORMATS:
        return "df-vortex", VORTEX_RUNNER_DIR
    return "df-parquet", PARQUET_RUNNER_DIR


def runner_bin(fmt: str, profile: str = "release") -> Path:
    name, runner_dir = runner_spec(fmt)
    return runner_dir / "target" / profile / name


def ensure_runner_bin(fmt: str, profile: str = "release") -> Path:
    bin_path = runner_bin(fmt, profile)
    if not bin_path.exists():
        raise SystemExit(
            f"Runner binary not found: {bin_path}. Run `python3 bench.py build` first."
        )
    return bin_path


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
    try:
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
                    log_status(
                        f"[progress] {label} still running (elapsed {fmt_duration(elapsed)}, output {fmt_bytes(sz)})"
                    )
                else:
                    log_status(f"[progress] {label} still running (elapsed {fmt_duration(elapsed)})")
                next_beat = now + heartbeat_secs
            time.sleep(0.5)
    except BaseException:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        raise


def parse_formats(raw: str) -> list[str]:
    fmts = list(dict.fromkeys(f.strip() for f in raw.split(",") if f.strip()))
    if not fmts:
        raise SystemExit(f"No formats specified. Valid: {', '.join(ALL_FORMATS)}")
    for f in fmts:
        if f not in ALL_FORMATS:
            raise SystemExit(f"Unknown format '{f}'. Valid: {', '.join(ALL_FORMATS)}")
    return fmts


def dataset_tag(suite: str, sf: str, rows: int | None = None) -> str:
    if suite == "tpch":
        return f"tpch-sf{sf}"
    if suite == "searchbench":
        n = rows if rows is not None else 100_000_000
        label = f"{n // 1_000_000}m" if n % 1_000_000 == 0 else str(n)
        return f"searchbench-{label}"
    if suite == "blockchain":
        return "blockchain"
    return "clickbench"


def cmd_build(args: argparse.Namespace) -> None:
    fmts = parse_formats(args.formats)
    if args.profile == "release":
        profile_flag = ["--release"]
    elif args.profile == "profiling":
        profile_flag = ["--profile", "profiling"]
    else:
        profile_flag = []

    targets: list[tuple[str, Path]] = []
    seen_targets: set[str] = set()
    for f in fmts:
        name, runner_dir = runner_spec(f)
        if name not in seen_targets:
            seen_targets.add(name)
            targets.append((name, runner_dir))

    t_all = time.monotonic()
    for idx, (name, cwd) in enumerate(targets, 1):
        log_status(f"=== [{idx}/{len(targets)}] Building {name} ({args.profile}) ===")
        run_cmd(["cargo", "build", *profile_flag], cwd=cwd, label=f"build {name}", heartbeat_secs=30.0)
    log_status(f"=== Build complete ({len(targets)} runner(s) in {fmt_duration(time.monotonic() - t_all)}) ===")


def _prepare_raw_source(args: argparse.Namespace, raw_dir: Path) -> tuple[Path, bool]:
    binary_as_string = args.suite == "clickbench"
    if args.source:
        return Path(args.source).resolve(), binary_as_string

    if args.suite == "tpch":
        expected_raw = [raw_dir / f"{t}.parquet" for t in TPCH_TABLES]
        if not all(p.exists() for p in expected_raw) or args.force:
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
        return raw_dir, binary_as_string

    if args.suite == "searchbench":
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
        return hits, binary_as_string

    if args.suite == "blockchain":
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
        return raw_dir, binary_as_string

    # clickbench
    hits = raw_dir / "hits.parquet"
    if not hits.exists() or args.force:
        print(f"Downloading ClickBench hits.parquet (~14 GB) to {hits}...", file=sys.stderr)
        tmp_hits = hits.with_name(hits.name + ".tmp")
        try:
            urllib.request.urlretrieve(CLICKBENCH_URL, tmp_hits)
            os.replace(tmp_hits, hits)
        except BaseException:
            tmp_hits.unlink(missing_ok=True)
            raise
    return hits, binary_as_string


def cmd_prepare(args: argparse.Namespace) -> None:
    fmts = parse_formats(args.formats)
    tag = dataset_tag(args.suite, args.sf, args.rows)
    base = DATA_DIR / tag
    raw_dir = base / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    src_path, binary_as_string = _prepare_raw_source(args, raw_dir)

    t_all = time.monotonic()
    tasks: list[tuple[int, str, list[str], Path, Path]] = []
    for idx, fmt in enumerate(fmts, 1):
        out_dir = base / fmt
        report_file = base / f"convert-{fmt}.json"
        if out_dir.exists() and report_file.exists() and not args.force:
            log_status(f"[{idx}/{len(fmts)}] [skip] {out_dir} already exists (use --force to reconvert)")
            continue
        bin_path = ensure_runner_bin(fmt, args.profile)
        if out_dir.exists():
            shutil.rmtree(out_dir)
        report_file.unlink(missing_ok=True)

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
        if fmt != "lance":
            cmd.extend(["--format", fmt])
        if binary_as_string:
            cmd.append("--binary-as-string")
        tasks.append((idx, fmt, cmd, out_dir, report_file))

    if tasks:
        max_workers = args.jobs if args.jobs and args.jobs > 0 else min(len(tasks), max(1, os.cpu_count() or 4))
        max_workers = min(max_workers, len(tasks))

        def _run_one(task: tuple[int, str, list[str], Path, Path]) -> str:
            idx, fmt, cmd, out_dir, report_file = task
            log_status(f"=== [{idx}/{len(fmts)}] Preparing {tag} / {fmt} ===")
            try:
                run_cmd(cmd, label=f"prepare {tag}/{fmt}", watch_dir=out_dir)
            except BaseException:
                if out_dir.exists():
                    shutil.rmtree(out_dir, ignore_errors=True)
                report_file.unlink(missing_ok=True)
                raise
            return fmt

        if max_workers == 1:
            for t in tasks:
                _run_one(t)
        else:
            log_status(f"=== Preparing {len(tasks)} format(s) for {tag} in parallel (jobs={max_workers}) ===")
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
    tag = dataset_tag(args.suite, args.sf, args.rows)
    base = DATA_DIR / tag
    out_dir = Path(args.results_dir) if args.results_dir else (RESULTS_DIR / tag)
    out_dir.mkdir(parents=True, exist_ok=True)
    queries_dir = QUERIES_DIR / args.suite

    t_all = time.monotonic()
    for idx, fmt in enumerate(fmts, 1):
        data_dir = base / fmt
        report_file = base / f"convert-{fmt}.json"
        if not data_dir.exists() or not report_file.exists():
            raise SystemExit(
                f"Prepared data missing or incomplete for {fmt}: {data_dir} "
                f"(expected both data dir and {report_file.name}). "
                f"Run `python3 bench.py prepare {args.suite}` first."
            )
        bin_path = ensure_runner_bin(fmt, args.profile)

        log_status(
            f"=== [{idx}/{len(fmts)}] Benchmarking {tag} / {fmt} (warmup={args.warmup}, iters={args.iterations}) ==="
        )
        out_json = out_dir / f"{fmt}.json"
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
        if fmt != "lance":
            cmd.extend(["--format", fmt])
        if fmt.startswith("parquet-") and args.encoded_pushdown is not None:
            cmd.extend(["--encoded-pushdown", args.encoded_pushdown])
        if args.queries:
            cmd.extend(["--queries", args.queries])
        if args.partitions:
            cmd.extend(["--partitions", str(args.partitions)])
        run_cmd(cmd, label=f"bench {tag}/{fmt}")

    log_status(f"=== Benchmark {tag} complete ({len(fmts)} format(s) in {fmt_duration(time.monotonic() - t_all)}) ===")
    print_report(out_dir, fmts)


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

    name_w = max(20, max(len(f) for f in fmts) + 2)
    vs_label = f"vs {baseline}"
    vs_w = max(14, len(vs_label) + 2)
    print(f"\n=== Storage Size ({results_dir.name}) ===")
    size_header = f"{'Format':<{name_w}} {'Size':>12} {vs_label:>{vs_w}}"
    print(size_header)
    print("-" * len(size_header))
    for fmt in fmts:
        sz = reports[fmt]["data_bytes"]
        ratio = (sz / base_bytes) if base_bytes else 0.0
        print(f"{fmt:<{name_w}} {fmt_bytes(sz):>12} {ratio:>{vs_w - 1}.2f}x")

    all_q = sorted({q["query"] for r in reports.values() for q in r["queries"]})
    by_fmt_q = {
        fmt: {q["query"]: q for q in reports[fmt]["queries"]} for fmt in fmts
    }

    col_w = max(18, max(len(f) for f in fmts) + 2)
    print(f"\n=== Query Median Latency (ms) ===")
    header = f"{'Query':<8}" + "".join(f"{fmt:>{col_w}}" for fmt in fmts)
    print(header)
    print("-" * len(header))

    mismatches: list[str] = []
    totals = {fmt: 0.0 for fmt in fmts}
    completed = {fmt: 0 for fmt in fmts}
    speedup_logs = {fmt: [] for fmt in fmts}
    verified_q = 0
    unverified_q = 0

    for qnum in all_q:
        row = f"Q{qnum:<7}"
        base_entry = by_fmt_q[baseline].get(qnum)
        base_ok = bool(base_entry and not base_entry.get("error"))
        base_rows = base_entry.get("row_count") if base_ok else None
        base_med = base_entry.get("median_ms") if base_ok else None
        query_verified = base_ok and base_rows is not None

        for fmt in fmts:
            entry = by_fmt_q[fmt].get(qnum)
            if not entry:
                row += f"{'-':>{col_w}}"
                query_verified = False
                continue
            if entry.get("error"):
                row += f"{'ERR':>{col_w}}"
                query_verified = False
                continue
            entry_rows = entry.get("row_count")
            if entry_rows is None:
                query_verified = False
            elif base_rows is not None and entry_rows != base_rows:
                mismatches.append(
                    f"Q{qnum}: {fmt} returned {entry_rows} rows vs {baseline} {base_rows}"
                )
            med = entry.get("median_ms")
            if med is None:
                row += f"{'-':>{col_w}}"
                continue
            totals[fmt] += med
            completed[fmt] += 1
            if base_med is not None and base_med > 0 and med > 0:
                speedup_logs[fmt].append(math.log(base_med / med))
            row += f"{med:>{col_w - 1}.2f} "
        print(row)
        if query_verified:
            verified_q += 1
        else:
            unverified_q += 1

    print("-" * len(header))
    total_q = len(all_q)
    tot_cells = []
    for f in fmts:
        if completed[f] == 0:
            tot_cells.append(f"{'-':>{col_w}}")
        elif completed[f] < total_q:
            cell = f"{totals[f]:.2f} ({completed[f]}/{total_q})"
            tot_cells.append(f"{cell:>{col_w}}")
        else:
            tot_cells.append(f"{totals[f]:>{col_w - 1}.2f} ")
    tot_row = f"{'TOTAL':<8}" + "".join(tot_cells)
    print(tot_row)

    geo_row = f"{'GEOMEAN':<8}"
    for fmt in fmts:
        logs = speedup_logs[fmt]
        if logs:
            geo = math.exp(sum(logs) / len(logs))
            if len(logs) < total_q:
                cell = f"{geo:.2f}x ({len(logs)}/{total_q})"
                geo_row += f"{cell:>{col_w}}"
            else:
                geo_row += f"{geo:>{col_w - 2}.2f}x "
        else:
            geo_row += f"{'-':>{col_w}}"
    print(geo_row + f"  (speedup vs {baseline})")

    if mismatches:
        print("\nWARNING: Row count mismatches detected:")
        for m in mismatches:
            print(f"  - {m}")
        if unverified_q > 0:
            print(f"({verified_q}/{total_q} queries fully verified; {unverified_q} skipped/errored/unverified.)")
    elif total_q == 0:
        print("\nNo queries found in reports.")
    elif unverified_q > 0:
        print(f"\nRow counts verified on {verified_q}/{total_q} queries ({unverified_q} skipped/errored/unverified).")
    else:
        print(f"\nAll query row counts matched across formats ({verified_q}/{total_q} queries verified).")


def cmd_report(args: argparse.Namespace) -> None:
    fmts = parse_formats(args.formats) if args.formats else None
    print_report(Path(args.results_dir), fmts)


def cmd_inspect(args: argparse.Namespace) -> None:
    fmts = parse_formats(args.formats)
    vortex_fmts = [f for f in fmts if f in VORTEX_FORMATS]
    if not vortex_fmts:
        raise SystemExit("inspect only supports Vortex formats (vortex, vortex-frse)")
    tag = dataset_tag(args.suite, args.sf, args.rows)
    base = DATA_DIR / tag
    bin_path = ensure_runner_bin("vortex-frse", args.profile)
    json_results: dict[str, object] = {}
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
        if args.json and len(vortex_fmts) > 1:
            res = subprocess.run(cmd, check=True, capture_output=True, text=True)
            json_results[fmt] = json.loads(res.stdout)
        else:
            subprocess.run(cmd, check=True)
            if len(vortex_fmts) > 1 and not args.json:
                print()
    if args.json and len(vortex_fmts) > 1:
        print(json.dumps(json_results, indent=2))


def _add_dataset_args(
    parser: argparse.ArgumentParser,
    *,
    default_sf: str = "1",
    default_formats: str | None = None,
    formats_help: str | None = None,
    profiles: tuple[str, ...] = PROFILES,
) -> None:
    parser.add_argument("suite", choices=SUITES)
    parser.add_argument("--sf", default=default_sf, help=f"TPC-H scale factor (default: {default_sf})")
    parser.add_argument("--rows", type=int, default=100_000_000, help="SearchBench row count (default: 100000000)")
    parser.add_argument(
        "--formats",
        default=default_formats if default_formats is not None else ",".join(ALL_FORMATS),
        help=formats_help,
    )
    parser.add_argument("--profile", choices=profiles, default="release")


def main() -> None:
    parser = argparse.ArgumentParser(description="Columnar format benchmark harness (DataFusion)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_build = sub.add_parser("build", help="Compile Rust benchmark runners")
    p_build.add_argument("--formats", default=",".join(ALL_FORMATS))
    p_build.add_argument("--profile", choices=PROFILES, default="release")
    p_build.set_defaults(func=cmd_build)

    p_prep = sub.add_parser("prepare", help="Generate/download dataset and convert to formats")
    _add_dataset_args(p_prep, profiles=("release", "debug"))
    p_prep.add_argument("--source", help="Existing raw parquet file or directory (skips download/fetch)")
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
    _add_dataset_args(p_run)
    p_run.add_argument("--queries", help="Comma-separated query IDs (e.g. 1,6,14)")
    p_run.add_argument("--warmup", type=int, default=1)
    p_run.add_argument("--iterations", type=int, default=3)
    p_run.add_argument("--partitions", type=int)
    p_run.add_argument(
        "--encoded-pushdown",
        choices=("true", "false"),
        default=None,
        help="Override Parquet compressed-domain predicate pushdown (true/false)",
    )
    p_run.add_argument("--results-dir")
    p_run.set_defaults(func=cmd_run)

    p_rep = sub.add_parser("report", help="Print comparison table from saved JSON results")
    p_rep.add_argument("results_dir")
    p_rep.add_argument("--formats")
    p_rep.set_defaults(func=cmd_report)

    p_insp = sub.add_parser("inspect", help="Inspect BtrBlocks encodings in Vortex datasets")
    _add_dataset_args(
        p_insp,
        default_sf="10",
        default_formats="vortex-frse",
        formats_help="Comma-separated Vortex formats (default: vortex-frse)",
    )
    p_insp.add_argument("--all-columns", action="store_true", help="Include non-string/binary columns")
    p_insp.add_argument("--json", action="store_true", help="Emit JSON")
    p_insp.set_defaults(func=cmd_inspect)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
