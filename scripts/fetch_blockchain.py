#!/usr/bin/env python3
"""Fetch active Parquet files for blocks, transactions, and logs from Cloudflare R2.

Reads the Delta Lake metadata solely to identify the active (non-reorged, compacted)
Parquet files for the requested chain and block_range partitions, then downloads and
merges them into flat Parquet files (`blocks.parquet`, `transactions.parquet`,
`logs.parquet`) so the benchmark runners operate purely over local columnar files
with zero Delta Lake dependency.

Requires S3_ENDPOINT, S3_ACCESS_KEY_ID, and S3_SECRET_ACCESS_KEY in the environment
(e.g. via `infisical run --projectId ... --env prod --`).
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable

TABLES = ("blocks", "transactions", "logs")
BUCKET = "blockchain-data"


def make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["S3_SECRET_ACCESS_KEY"],
        region_name="auto",
    )


def delta_storage_options() -> dict[str, str]:
    return {
        "AWS_ENDPOINT_URL": os.environ["S3_ENDPOINT"],
        "AWS_ACCESS_KEY_ID": os.environ["S3_ACCESS_KEY_ID"],
        "AWS_SECRET_ACCESS_KEY": os.environ["S3_SECRET_ACCESS_KEY"],
        "AWS_REGION": "auto",
    }


def download_one(s3, key: str, dest: Path) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    s3.download_file(BUCKET, key, str(dest))
    return dest


def _align_table_to_schema(tbl: pa.Table, target_schema: pa.Schema) -> pa.Table:
    if tbl.schema.equals(target_schema):
        return tbl
    arrays = []
    for field in target_schema:
        idx = tbl.schema.get_field_index(field.name)
        if idx == -1:
            arrays.append(pa.nulls(tbl.num_rows, type=field.type))
        else:
            col = tbl.column(idx)
            if col.type != field.type:
                col = col.cast(field.type)
            arrays.append(col)
    return pa.Table.from_arrays(arrays, schema=target_schema)


def _merge_parquet_files(local_paths: list[Path], out_path: Path) -> int:
    """Merge local Parquet files into a single Zstd-compressed Parquet file atomically."""
    parquet_files = [pq.ParquetFile(p) for p in local_paths]
    target_schema = pa.unify_schemas(
        [pf.schema_arrow for pf in parquet_files],
        promote_options="permissive",
    )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_name(out_path.name + ".tmp")
    writer = None
    total_rows = 0
    wrote_any = False
    try:
        writer = pq.ParquetWriter(tmp_path, target_schema, compression="zstd")
        for pf in parquet_files:
            for rg in range(pf.num_row_groups):
                tbl = _align_table_to_schema(pf.read_row_group(rg), target_schema)
                writer.write_table(tbl)
                total_rows += tbl.num_rows
                wrote_any = True
        if not wrote_any:
            writer.write_table(target_schema.empty_table())
        writer.close()
        writer = None
        os.replace(tmp_path, out_path)
    except BaseException:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
        tmp_path.unlink(missing_ok=True)
        raise
    return total_rows


def fetch_table(
    s3,
    storage_opts: dict[str, str],
    chain: str,
    table: str,
    block_ranges: list[int],
    out_path: Path,
    workers: int,
) -> tuple[int, int]:
    block_ranges = list(dict.fromkeys(block_ranges))
    dt = DeltaTable(f"s3://{BUCKET}/{chain}/{table}", storage_options=storage_opts)
    uris: list[str] = []
    for br in block_ranges:
        part_uris = dt.file_uris(partition_filters=[("block_range", "=", br)])
        uris.extend(sorted(part_uris))

    if not uris:
        raise SystemExit(f"No active parquet files found for {chain}/{table} in block_ranges={block_ranges}")

    keys = [u.replace(f"s3://{BUCKET}/", "", 1) for u in uris]
    print(f"[fetch] {chain}/{table}: {len(keys)} active parquet files -> {out_path}", file=sys.stderr)

    with tempfile.TemporaryDirectory(prefix=f"fetch-{table}-") as tmpdir:
        tmp = Path(tmpdir)
        local_paths = [tmp / f"part_{i:04d}.parquet" for i in range(len(keys))]
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(download_one, s3, k, p) for k, p in zip(keys, local_paths)]
            for fut in futures:
                fut.result()

        # Stream row-group by row-group into a single Zstd-compressed Parquet file
        # to keep memory usage bounded.
        total_rows = _merge_parquet_files(local_paths, out_path)

    size_bytes = out_path.stat().st_size
    print(
        f"[done]  {chain}/{table}: {total_rows:,} rows, {size_bytes / (1024**2):.1f} MiB",
        file=sys.stderr,
    )
    return total_rows, size_bytes


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--chain", default="ethereum", help="Chain name in R2 (default: ethereum)")
    ap.add_argument(
        "--block-ranges",
        default="3692,3693",
        help="Comma-separated block_range partition IDs (default: 3692,3693)",
    )
    ap.add_argument("--out-dir", required=True, help="Output directory for blocks/transactions/logs .parquet")
    ap.add_argument("--workers", type=int, default=8, help="Parallel S3 download threads (default: 8)")
    ap.add_argument("--force", action="store_true", help="Overwrite existing output files")
    args = ap.parse_args()

    for var in ("S3_ENDPOINT", "S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY"):
        if var not in os.environ:
            raise SystemExit(f"Missing required env var {var}. Run under infisical run.")

    block_ranges = list(dict.fromkeys(int(x.strip()) for x in args.block_ranges.split(",") if x.strip()))
    if not block_ranges:
        raise SystemExit("--block-ranges must contain at least one integer partition ID")
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    s3 = make_s3_client()
    storage_opts = delta_storage_options()

    for table in TABLES:
        out_path = out_dir / f"{table}.parquet"
        if out_path.exists() and not args.force:
            print(f"[skip]  {out_path} already exists (use --force to overwrite)", file=sys.stderr)
            continue
        fetch_table(s3, storage_opts, args.chain, table, block_ranges, out_path, args.workers)


if __name__ == "__main__":
    main()
