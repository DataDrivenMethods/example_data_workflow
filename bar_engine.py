"""
bar_engine.py -- streaming one-minute bars and VWAP from md.events to md.bars.1m.

Eligible trades: TRADE events that are printable and not crosses (auction
prints, trade_kind 'Q'), during regular hours 09:30-16:00. The same rule is
used by query.py, so streaming and batch VWAP can be compared.

A bar for minute m is published when the partition's event time reaches
minute m+1 (event time, not wall-clock time, so the result does not depend
on replay speed).

Restart behaviour: the engine first reads md.bars.1m to find the last bar
already published for each symbol, then rebuilds from the beginning of
md.events and publishes only newer bars. Restarting never duplicates a bar.

    python bar_engine.py                 # schema v1
    python bar_engine.py --schema v2     # adds n_trades (compatible: has a default)
    python bar_engine.py --schema v2_bad # adds n_trades without default: rejected
"""

from __future__ import annotations

import argparse
import time

from confluent_kafka import OFFSET_BEGINNING, KafkaError, TopicPartition
from confluent_kafka.schema_registry.error import SchemaRegistryError

import common as C

GROUP = 'bar-engine'


def eligible(ev) -> bool:
    return (ev['type'] == 'TRADE' and ev['printable'] and ev['trade_kind'] != 'Q'
            and C.OPEN_NS <= ev['ts_ns'] < C.CLOSE_NS)


def last_published() -> dict[str, int]:
    """symbol -> start_ns of the newest bar already in md.bars.1m."""
    codec = C.AvroCodec(C.TOPIC_BARS)
    cons = C.consumer(f'bar-engine-scan-{time.time_ns()}', {'enable.auto.commit': False})
    md = cons.list_topics(C.TOPIC_BARS, timeout=10).topics[C.TOPIC_BARS]
    parts, ends = [], {}
    for p in md.partitions:
        lo, hi = cons.get_watermark_offsets(TopicPartition(C.TOPIC_BARS, p), timeout=10)
        if hi > lo:
            parts.append(TopicPartition(C.TOPIC_BARS, p, OFFSET_BEGINNING))
            ends[p] = hi - 1
    last: dict[str, int] = {}
    if parts:
        cons.assign(parts)
        while ends:
            msg = cons.poll(1.0)
            if msg is None or msg.error():
                continue
            b = codec.decode(msg)
            last[b['symbol']] = max(last.get(b['symbol'], -1), b['start_ns'])
            if msg.offset() >= ends.get(msg.partition(), float('inf')):
                ends.pop(msg.partition(), None)
    cons.close()
    return last


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--schema', default='v1', choices=['v1', 'v2', 'v2_bad'],
                    help='bar schema version to publish with (default v1)')
    args = ap.parse_args()

    bars_codec = C.AvroCodec(C.TOPIC_BARS, f'bar_{args.schema}')
    with_n = args.schema != 'v1'
    # fail fast if the registry rejects the schema (e.g. v2_bad under BACKWARD)
    probe = {'symbol': 'TEST', 'start_ns': 0, 'minute': '00:00', 'open': 0.0, 'high': 0.0,
             'low': 0.0, 'close': 0.0, 'volume': 0, 'vwap': 0.0}
    if with_n:
        probe['n_trades'] = 0
    try:
        bars_codec.value(probe)
    except SchemaRegistryError as e:
        print(f'Schema Registry rejected bar_{args.schema}.avsc:\n  {e}')
        return
    print(f'publishing bars with schema bar_{args.schema}.avsc')

    done = last_published()
    if done:
        print('already published up to: ' + ', '.join(
            f'{s} {C.ns_to_hhmmss(t, 0)[:5]}' for s, t in sorted(done.items())))

    events = C.AvroCodec(C.TOPIC_EVENTS)
    prod = C.producer()
    cons = C.consumer(GROUP)
    stop = C.Stop()

    open_bars: dict[str, dict] = {}            # symbol -> bar being built
    clock: dict[int, int] = {}                 # partition -> latest event time
    sym_part: dict[str, int] = {}
    n_pub = 0

    def on_assign(c, partitions):
        open_bars.clear()
        clock.clear()
        for p in partitions:
            p.offset = OFFSET_BEGINNING
        c.assign(partitions)
        print(f'assigned partitions {[p.partition for p in partitions]}: rebuilding from the beginning',
              flush=True)

    cons.subscribe([C.TOPIC_EVENTS], on_assign=on_assign)

    def close_bars(partition, now_ns):
        nonlocal n_pub
        minute_now = now_ns // C.NS_PER_MIN * C.NS_PER_MIN
        for sym in [s for s, b in open_bars.items()
                    if sym_part.get(s) == partition and b['start_ns'] < minute_now]:
            b = open_bars.pop(sym)
            if b['start_ns'] <= done.get(sym, -1):
                continue                                   # published before a restart
            out = {k: b[k] for k in ('symbol', 'start_ns', 'minute', 'open', 'high',
                                     'low', 'close', 'volume')}
            out['vwap'] = b['pv'] / b['volume'] / C.PRICE_SCALE
            if with_n:
                out['n_trades'] = b['n']
            C.produce(prod, C.TOPIC_BARS, bars_codec.key(sym), bars_codec.value(out))
            done[sym] = b['start_ns']
            n_pub += 1

    t_report = time.time()
    try:
        while not stop:
            msg = cons.poll(0.5)
            prod.poll(0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print('consumer error:', msg.error())
                continue
            ev = events.decode(msg)
            p, ts = msg.partition(), ev['ts_ns']
            sym_part[ev['symbol']] = p
            if ts > clock.get(p, -1):
                clock[p] = ts
                close_bars(p, ts)
            if not eligible(ev):
                continue
            sym, px, sh = ev['symbol'], ev['price'], ev['shares']
            start = ts // C.NS_PER_MIN * C.NS_PER_MIN
            b = open_bars.get(sym)
            if b is None:
                pxd = px / C.PRICE_SCALE
                open_bars[sym] = {'symbol': sym, 'start_ns': start,
                                  'minute': C.ns_to_hhmmss(start, 0)[:5],
                                  'open': pxd, 'high': pxd, 'low': pxd, 'close': pxd,
                                  'volume': sh, 'pv': px * sh, 'n': 1}
            else:
                pxd = px / C.PRICE_SCALE
                b['high'] = max(b['high'], pxd)
                b['low'] = min(b['low'], pxd)
                b['close'] = pxd
                b['volume'] += sh
                b['pv'] += px * sh
                b['n'] += 1
            if time.time() - t_report >= 5:
                print(f'{C.ns_to_hhmmss(ts, 0)}  bars published {n_pub:,}', flush=True)
                t_report = time.time()
    finally:
        prod.flush(10)
        cons.close()
        print(f'bar engine stopped ({n_pub:,} bars published this run)')


if __name__ == '__main__':
    main()
