#!/usr/bin/env python3
"""Stream a row-limited prefix of a parquet file to a local parquet.

Used by `bench.py prepare searchbench`: reads only the row groups needed
to reach <rows> (HTTP byte-range when SOURCE is a URL), slicing the final group
for exactly <rows>. Schema preserved verbatim so engines read it like a real part.

    slice_parquet.py SOURCE --rows N --out PATH   # write first N rows of SOURCE
    slice_parquet.py SOURCE --count               # print SOURCE's row count

SOURCE is an http(s) URL or a local path. Requires pyarrow + requests.
"""
import argparse
import os
import sys
from pathlib import Path

import pyarrow.parquet as pq


class HttpRangeFile:
    """Minimal seekable, read-only file backed by HTTP byte-range requests.

    pyarrow reads only the footer + requested row-group byte ranges, so this
    fetches just those bytes, never the whole file.
    """

    def __init__(self, url):
        import requests
        self.url = url
        self.s = requests.Session()
        self.bytes_read = 0
        self._closed = False
        try:
            with self.s.head(url, allow_redirects=True, timeout=60) as r:
                r.raise_for_status()
                size = r.headers.get("Content-Length")
            if size is None:
                # No length on HEAD; get one byte, read total from Content-Range
                with self.s.get(
                    url, headers={"Range": "bytes=0-0"}, timeout=60, stream=True
                ) as r:
                    r.raise_for_status()
                    content_range = r.headers.get("Content-Range")
                    if not content_range or "/" not in content_range:
                        raise RuntimeError(
                            f"Missing or invalid Content-Range header: {content_range!r}"
                        )
                    size = content_range.split("/")[-1]
            self.size = int(size)
            self.pos = 0
        except BaseException:
            self.close()
            raise

    def seek(self, offset, whence=0):
        if whence == 0:
            new_pos = offset
        elif whence == 1:
            new_pos = self.pos + offset
        elif whence == 2:
            new_pos = self.size + offset
        else:
            raise ValueError(f"invalid whence ({whence}, should be 0, 1 or 2)")
        if new_pos < 0:
            raise ValueError(f"negative seek position {new_pos}")
        self.pos = new_pos
        return self.pos

    def tell(self):
        return self.pos

    def read(self, n=-1):
        end = (self.size if n is None or n < 0 else min(self.pos + n, self.size)) - 1
        if self.pos > end:
            return b""
        with self.s.get(
            self.url,
            headers={"Range": f"bytes={self.pos}-{end}"},
            timeout=300,
            stream=True,
        ) as r:
            r.raise_for_status()
            if r.status_code != 206 and not (r.status_code == 200 and self.pos == 0 and end == self.size - 1):
                raise RuntimeError(
                    f"Expected HTTP 206 Partial Content for Range bytes={self.pos}-{end}, got {r.status_code}"
                )
            data = r.content
        self.pos += len(data)
        self.bytes_read += len(data)
        return data

    def readable(self): return True
    def seekable(self): return True
    def writable(self): return False

    def close(self):
        if not self._closed:
            self._closed = True
            self.s.close()

    @property
    def closed(self):
        return self._closed


def open_source(source):
    if source.startswith(("http://", "https://")):
        return HttpRangeFile(source)
    return open(source, "rb")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("source", help="http(s) URL or local path of the parquet")
    ap.add_argument("--rows", type=int, help="number of rows to write")
    ap.add_argument("--out", help="output parquet path")
    ap.add_argument("--count", action="store_true",
                    help="print the source's total row count and exit")
    args = ap.parse_args()

    src = open_source(args.source)
    try:
        pf = pq.ParquetFile(src)

        if args.count:
            print(pf.metadata.num_rows)
            return

        if args.rows is None or not args.out:
            ap.error("--rows and --out are required unless --count is given")

        total = pf.metadata.num_rows
        if args.rows <= 0:
            sys.exit(f"--rows must be positive, got {args.rows}")
        if args.rows > total:
            sys.exit(f"requested {args.rows} rows but source has only {total}")

        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = out_path.with_name(out_path.name + ".tmp")
        writer = None
        written = 0
        try:
            for rg in range(pf.num_row_groups):
                tbl = pf.read_row_group(rg)
                if written + tbl.num_rows > args.rows:
                    tbl = tbl.slice(0, args.rows - written)
                if writer is None:
                    writer = pq.ParquetWriter(tmp_path, tbl.schema)
                writer.write_table(tbl)
                written += tbl.num_rows
                if written >= args.rows:
                    break
            if writer is not None:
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

        fetched = getattr(src, "bytes_read", None)
        note = f", fetched {fetched/1e6:.0f} MB" if fetched is not None else ""
        print(f"wrote {written} rows -> {args.out}{note}", file=sys.stderr)
    finally:
        src.close()


if __name__ == "__main__":
    main()
