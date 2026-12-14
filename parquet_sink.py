"""
parquet_sink.py -- consume md.events and write Parquet files that can be
queried while the day is still running.

Every --flush-seconds of wall-clock time, for each partition with new events:
  1. write   data/parquet/events/date=2019-10-30/.part-p1-000000012345-000000023456.parquet
  2. rename  to part-p1-000000012345-000000023456.parquet   (atomic: readers never
             see a half-written file; names starting with '.' are ignored by
             DuckDB, Polars, pyarrow and Spark)
  3. commit  the Kafka offsets of the rows written
  4. update  _progress.json: per partition, the latest event time fully written,
             and the watermark = the minimum of those over partitions.
             Any query window ending at or before the watermark is complete.

File names carry the Kafka partition and offset range, so they never collide.
Delivery is at-least-once: if the sink is killed between steps 2 and 3, the
same rows are written again after a restart. kafka_partition and
kafka_offset (or seq) identify duplicates; compact.py removes them.

    python parquet_sink.py                    # flush every 5 s
    python parquet_sink.py --flush-seconds 2
"""

from __future__ import annotations

import argparse
import json
import os
import time

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import KafkaError, TopicPartition

import common as C

GROUP = 'parquet-sink'

SCHEMA = pa.schema([
    ('seq', pa.int64()), ('ts_ns', pa.int64()), ('ts', pa.timestamp('ns')),
    ('symbol', pa.string()), ('type', pa.string()), ('order_id', pa.int64()),
    ('side', pa.string()), ('price', pa.int64()), ('shares', pa.int64()),
    ('trade_kind', pa.string()), ('printable', pa.bool_()), ('status', pa.string()),
    ('src', pa.string()), ('kafka_partition', pa.int32()), ('kafka_offset', pa.int64()),
])


def day_epoch_ns() -> int:
    """Midnight of the trade date as nanoseconds since the epoch (naive, i.e. ET wall time)."""
    import datetime as dt
    midnight = dt.datetime(C.TRADE_DATE.year, C.TRADE_DATE.month, C.TRADE_DATE.day)
    return int((midnight - dt.datetime(1970, 1, 1)).total_seconds()) * C.NS_PER_S


def load_progress() -> dict:
    if C.PROGRESS_FILE.exists():
        return json.loads(C.PROGRESS_FILE.read_text())
    return {'partitions': {}, 'watermark_ns': None, 'watermark': None, 'files': 0, 'rows': 0}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--flush-seconds', type=float, default=5.0,
                    help='write a file per partition this often (wall clock, default 5)')
    ap.add_argument('--max-rows', type=int, default=500_000,
                    help='also write when a partition buffers this many rows')
    args = ap.parse_args()

    C.EVENTS_DIR.mkdir(parents=True, exist_ok=True)
    events = C.AvroCodec(C.TOPIC_EVENTS)
    cons = C.consumer(GROUP, {'enable.auto.commit': False})
    stop = C.Stop()
    progress = load_progress()
    midnight = day_epoch_ns()

    buffers: dict[int, list[dict]] = {}

    def flush(partitions=None):
        written = []
        for p in sorted(partitions if partitions is not None else list(buffers)):
            rows = buffers.get(p)
            if not rows:
                continue
            first, last = rows[0]['kafka_offset'], rows[-1]['kafka_offset']
            name = f'part-p{p}-{first:012d}-{last:012d}.parquet'
            tmp, final = C.EVENTS_DIR / ('.' + name), C.EVENTS_DIR / name
            pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), tmp,
                           compression='zstd')
            os.replace(tmp, final)                                   # step 2
            written.append(TopicPartition(C.TOPIC_EVENTS, p, last + 1))
            pp = progress['partitions'].setdefault(str(p), {})
            pp.update(last_offset=last, last_ts_ns=rows[-1]['ts_ns'],
                      last_ts=C.ns_to_hhmmss(rows[-1]['ts_ns']))
            progress['files'] += 1
            progress['rows'] += len(rows)
            buffers[p] = []
        if written:
            cons.commit(offsets=written, asynchronous=False)         # step 3
            update_watermark()
            C.write_json_atomic(C.PROGRESS_FILE, progress)           # step 4
        return len(written)

    def update_watermark():
        # A partition is complete up to its last written event time. A partition
        # that is fully consumed and written (nothing buffered, nothing more in
        # Kafka) holds no older events, so it is complete up to the latest time
        # written anywhere: the replayer publishes in time order.
        parts = progress['partitions']
        if not parts:
            return
        latest = max(v['last_ts_ns'] for v in parts.values())
        eff = []
        for tp in cons.assignment():
            p = tp.partition
            mine = parts.get(str(p), {}).get('last_ts_ns')
            _, hi = cons.get_watermark_offsets(tp, timeout=2)
            pos = cons.position([tp])[0].offset
            caught_up = not buffers.get(p) and (hi == 0 or (pos >= 0 and pos >= hi))
            if caught_up:
                eff.append(latest)
            elif mine is None:
                return                      # a partition with unwritten data: unknown
            else:
                eff.append(mine)
        if eff:
            progress['watermark_ns'] = min(eff)
            progress['watermark'] = C.ns_to_hhmmss(min(eff))
            progress['updated'] = time.strftime('%H:%M:%S')

    def on_revoke(c, partitions):
        flush([p.partition for p in partitions if p.partition in buffers])

    cons.subscribe([C.TOPIC_EVENTS], on_revoke=on_revoke)
    print(f'writing to {C.EVENTS_DIR}  (flush every {args.flush_seconds:g} s)', flush=True)

    t_flush = time.time()
    try:
        while not stop:
            msg = cons.poll(0.2)
            if msg is not None and not msg.error():
                ev = events.decode(msg)
                ev['ts'] = midnight + ev['ts_ns']
                ev['kafka_partition'] = msg.partition()
                ev['kafka_offset'] = msg.offset()
                rows = buffers.setdefault(msg.partition(), [])
                rows.append(ev)
                if len(rows) >= args.max_rows:
                    flush([msg.partition()])
            elif msg is not None and msg.error().code() != KafkaError._PARTITION_EOF:
                print('consumer error:', msg.error())
            if time.time() - t_flush >= args.flush_seconds:
                pending = sum(len(r) for r in buffers.values())
                if flush():
                    print(f'flushed {pending:>8,} rows  files {progress["files"]:>5,}  '
                          f'watermark {progress["watermark"]}', flush=True)
                t_flush = time.time()
    finally:
        flush()
        cons.close()
        print(f'sink stopped; watermark {progress["watermark"]}')


if __name__ == '__main__':
    main()
