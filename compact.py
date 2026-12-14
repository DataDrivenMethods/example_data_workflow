"""
compact.py -- end-of-day rewrite: merge the sink's many small part files into
one file per symbol, sorted by time, without duplicates.

    python compact.py                  # writes data/parquet/compacted/date=2019-10-30/symbol=XXX/
    python compact.py --delete-parts   # and then removes the part files

Run it after the replay has finished and the sink has written everything
(stop the sink first, or check `python query.py status`). The result is the
"historical database" layout: partitioned by date and symbol, sorted by time.
Query it with  python query.py --source compacted ...
"""

from __future__ import annotations

import argparse
import shutil
import time

import duckdb

import common as C


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--delete-parts', action='store_true', help='remove the part files afterwards')
    args = ap.parse_args()

    parts = sorted(C.EVENTS_DIR.glob('part-*.parquet'))
    if not parts:
        raise SystemExit(f'no part files in {C.EVENTS_DIR}')
    tmp = C.COMPACTED_DIR.with_name('.' + C.COMPACTED_DIR.name + '.tmp')
    C.COMPACTED_DIR.parent.mkdir(parents=True, exist_ok=True)
    if tmp.exists():
        shutil.rmtree(tmp)
    t = time.perf_counter()
    con = duckdb.connect()
    con.execute(f"""
        COPY (
            SELECT * EXCLUDE (kafka_partition, kafka_offset)
            FROM read_parquet('{C.EVENTS_DIR / "part-*.parquet"}')
            QUALIFY row_number() OVER (PARTITION BY seq) = 1      -- drop duplicates
            ORDER BY symbol, ts_ns, seq
        ) TO '{tmp}' (FORMAT PARQUET, PARTITION_BY (symbol), COMPRESSION zstd)
    """)
    if C.COMPACTED_DIR.exists():
        shutil.rmtree(C.COMPACTED_DIR)
    tmp.rename(C.COMPACTED_DIR)                 # swap in the new layout in one step
    n_in, = con.execute(f"SELECT count(*) FROM read_parquet('{C.EVENTS_DIR / 'part-*.parquet'}')").fetchone()
    n_out, = con.execute(f"SELECT count(*) FROM read_parquet('{C.COMPACTED_DIR / '**' / '*.parquet'}')").fetchone()
    files = sorted(C.COMPACTED_DIR.glob('**/*.parquet'))
    print(f'{len(parts):,} part files, {n_in:,} rows  ->  {len(files)} files, {n_out:,} rows '
          f'({n_in - n_out:,} duplicates removed) in {time.perf_counter() - t:.1f} s')
    for f in files:
        print(f'  {f.relative_to(C.PARQUET_ROOT)}  {f.stat().st_size / 1e6:6.1f} MB')
    if args.delete_parts:
        for p in parts:
            p.unlink()
        print(f'deleted {len(parts):,} part files')


if __name__ == '__main__':
    main()
