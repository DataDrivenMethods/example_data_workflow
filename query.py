"""
query.py -- query the Parquet files with DuckDB while the replay is running.

    python query.py status
    python query.py vwap --start 10:00 --end 10:30
    python query.py vwap --start 10:00 --end 10:30 --symbols AAPL MSFT
    python query.py sql "SELECT symbol, count(*) FROM trades GROUP BY 1"

Views available to sql:
    events   every normalized event (all columns of the sink's files)
    trades   eligible trades: printable, not crosses; px in dollars

Time windows are half-open, [start, end), in market time (ET). vwap checks the
window against the sink's watermark (complete or still being written) and,
for minute-aligned windows in regular hours, compares the result with the
streaming VWAP from md.bars.1m (parity check).

--source compacted reads the end-of-day files written by compact.py instead.
"""

from __future__ import annotations

import argparse
import json
import sys
import time

import duckdb

import common as C


def connect(source: str, dedupe: bool) -> duckdb.DuckDBPyConnection:
    if source == 'parts':
        files = list(C.EVENTS_DIR.glob('part-*.parquet'))
        pattern = str(C.EVENTS_DIR / 'part-*.parquet')
    else:
        files = list(C.COMPACTED_DIR.glob('**/*.parquet'))
        pattern = str(C.COMPACTED_DIR / '**' / '*.parquet')
    if not files:
        sys.exit(f'no Parquet files yet in {C.EVENTS_DIR if source == "parts" else C.COMPACTED_DIR}')
    con = duckdb.connect()
    read = f"read_parquet('{pattern}', hive_partitioning = {str(source == 'compacted').lower()})"
    if dedupe:   # at-least-once delivery: keep one row per seq
        read = f'(SELECT * FROM {read} QUALIFY row_number() OVER (PARTITION BY seq) = 1)'
    con.execute(f'CREATE VIEW events AS SELECT * FROM {read}')
    con.execute("""
        CREATE VIEW trades AS
        SELECT seq, ts_ns, ts, symbol, side, price / 10000.0 AS px, shares, trade_kind
        FROM events
        WHERE type = 'TRADE' AND printable AND trade_kind <> 'Q'
    """)
    return con


def progress() -> dict | None:
    return json.loads(C.PROGRESS_FILE.read_text()) if C.PROGRESS_FILE.exists() else None


def cmd_status(args) -> None:
    pr = progress()
    con = connect(args.source, False)
    n_files = (len(list(C.EVENTS_DIR.glob('part-*.parquet'))) if args.source == 'parts'
               else len(list(C.COMPACTED_DIR.glob('**/*.parquet'))))
    rows, first, last, nsym, dup = con.execute("""
        SELECT count(*), min(ts_ns), max(ts_ns), count(DISTINCT symbol),
               count(*) - count(DISTINCT seq)
        FROM events""").fetchone()
    print(f'source      {args.source}: {n_files:,} files, {rows:,} events, {nsym} symbols')
    print(f'time range  {C.ns_to_hhmmss(first)} to {C.ns_to_hhmmss(last)}')
    print(f'duplicates  {dup:,}' + ('  (use --dedupe)' if dup else ''))
    if pr and args.source == 'parts':
        print(f'watermark   {pr["watermark"]}   (sink updated {pr.get("updated", "-")})')
        for p, v in sorted(pr['partitions'].items()):
            print(f'  partition {p}: written to offset {v["last_offset"]:,}, event time {v["last_ts"]}')
    con.sql("""
        SELECT symbol, count(*) AS events,
               count(*) FILTER (WHERE type = 'TRADE') AS trades
        FROM events GROUP BY symbol ORDER BY symbol""").show()


def bars_from_kafka(symbols) -> dict[str, list[dict]]:
    """All bars currently in md.bars.1m, by symbol."""
    from confluent_kafka import OFFSET_BEGINNING, TopicPartition
    codec = C.AvroCodec(C.TOPIC_BARS)
    cons = C.consumer(f'query-{time.time_ns()}', {'enable.auto.commit': False})
    md = cons.list_topics(C.TOPIC_BARS, timeout=10).topics[C.TOPIC_BARS]
    parts, ends = [], {}
    for p in md.partitions:
        lo, hi = cons.get_watermark_offsets(TopicPartition(C.TOPIC_BARS, p), timeout=10)
        if hi > lo:
            parts.append(TopicPartition(C.TOPIC_BARS, p, OFFSET_BEGINNING))
            ends[p] = hi - 1
    out: dict[str, list[dict]] = {}
    if parts:
        cons.assign(parts)
        while ends:
            msg = cons.poll(1.0)
            if msg is None or msg.error():
                continue
            b = codec.decode(msg)
            if not symbols or b['symbol'] in symbols:
                out.setdefault(b['symbol'], []).append(b)
            if msg.offset() >= ends.get(msg.partition(), float('inf')):
                ends.pop(msg.partition(), None)
    cons.close()
    return out


def cmd_vwap(args) -> None:
    t0, t1 = C.hhmmss_to_ns(args.start), C.hhmmss_to_ns(args.end)
    if t1 <= t0:
        sys.exit('--end must be after --start')
    pr = progress()
    if args.source == 'parts':
        wm = pr['watermark_ns'] if pr else None
        if wm is None:
            print('watermark unknown: the sink has not written anything yet')
        elif t1 - 1 <= wm:
            print(f'window complete (data written up to {pr["watermark"]})')
        else:
            print(f'WARNING: window not complete: data written up to {pr["watermark"]}; '
                  f'result covers only part of the window')

    con = connect(args.source, args.dedupe)
    sym_filter = ''
    params = [t0, t1]
    if args.symbols:
        sym_filter = f"AND symbol IN ({', '.join('?' * len(args.symbols))})"
        params += args.symbols
    t = time.perf_counter()
    rows = con.execute(f"""
        SELECT symbol,
               sum(px * shares) / sum(shares) AS vwap,
               sum(shares)                    AS volume,
               count(*)                       AS trades
        FROM trades
        WHERE ts_ns >= ? AND ts_ns < ? {sym_filter}
        GROUP BY symbol ORDER BY symbol""", params).fetchall()
    ms = (time.perf_counter() - t) * 1000
    print(f'\nVWAP over [{args.start}, {args.end})  from Parquet ({ms:.0f} ms)')

    aligned = t0 % C.NS_PER_MIN == 0 and t1 % C.NS_PER_MIN == 0
    rth = C.OPEN_NS <= t0 and t1 <= C.CLOSE_NS
    stream = bars_from_kafka(set(args.symbols or [])) if (aligned and rth and not args.no_bars) else {}
    print(f'{"symbol":<7}{"vwap":>12}{"volume":>12}{"trades":>8}'
          + (f'{"bars vwap":>12}{"bars vol":>12}{"diff":>10}' if stream else ''))
    for sym, vwap, vol, n in rows:
        line = f'{sym:<7}{vwap:>12.4f}{vol:>12,}{n:>8,}'
        if stream:
            bs = [b for b in stream.get(sym, []) if t0 <= b['start_ns'] < t1]
            have = {b['start_ns'] for b in bs}
            v = sum(b['volume'] for b in bs)
            if v:
                bv = sum(b['vwap'] * b['volume'] for b in bs) / v
                line += f'{bv:>12.4f}{v:>12,}{bv - vwap:>10.1e}'
                last = max(have)
                if last < t1 - C.NS_PER_MIN:
                    line += f'  (bars only to {C.ns_to_hhmmss(last, 0)[:5]})'
            else:
                line += f'{"-":>12}{"-":>12}'
        print(line)
    if not stream and not args.no_bars:
        print('(parity check needs a minute-aligned window within 09:30-16:00)')


def cmd_sql(args) -> None:
    con = connect(args.source, args.dedupe)
    t = time.perf_counter()
    rel = con.sql(args.query)
    if rel is None:
        return
    rel.show(max_rows=args.max_rows)
    print(f'({(time.perf_counter() - t) * 1000:.0f} ms)')


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--source', choices=['parts', 'compacted'], default='parts',
                    help='intraday part files (default) or end-of-day compacted files')
    ap.add_argument('--dedupe', action='store_true',
                    help='drop duplicate rows (possible after a hard kill of the sink)')
    sub = ap.add_subparsers(dest='cmd', required=True)
    sub.add_parser('status', help='files, rows, watermark')
    v = sub.add_parser('vwap', help='VWAP over a time window, with parity check')
    v.add_argument('--start', required=True, help='HH:MM[:SS]')
    v.add_argument('--end', required=True, help='HH:MM[:SS] (exclusive)')
    v.add_argument('--symbols', nargs='*')
    v.add_argument('--no-bars', action='store_true', help='skip the comparison with md.bars.1m')
    s = sub.add_parser('sql', help='run SQL against the views events and trades')
    s.add_argument('query')
    s.add_argument('--max-rows', type=int, default=40)
    args = ap.parse_args()
    {'status': cmd_status, 'vwap': cmd_vwap, 'sql': cmd_sql}[args.cmd](args)


if __name__ == '__main__':
    main()
