"""
dashboard.py -- live terminal view of top of book (md.tob) and the latest
one-minute bar (md.bars.1m) per symbol.

Each run uses a new consumer group and starts from the beginning of both
topics. md.tob is compacted, so a dashboard started late reads little more
than the latest quote per symbol and is current at once.

The screen always shows the latest state per symbol (it is conflated: older
updates are simply overwritten). Use --slow to make the dashboard a slow
consumer: its lag (messages behind the end of each topic) grows, while the
other services are unaffected.

    python dashboard.py
    python dashboard.py --slow 5      # sleep 5 ms per message
"""

from __future__ import annotations

import argparse
import os
import sys
import time

from confluent_kafka import KafkaError

import common as C


def lag(cons) -> dict[str, int]:
    out: dict[str, int] = {}
    for tp in cons.assignment():
        lo, hi = cons.get_watermark_offsets(tp, timeout=1, cached=False)
        pos = cons.position([tp])[0].offset
        out[tp.topic] = out.get(tp.topic, 0) + max(0, hi - (pos if pos >= 0 else lo))
    return out


def fmt(x, spec):
    return format(x, spec) if x is not None else '-'.rjust(len(format(0, spec)))


def render(tob, bars, n, rate, lags, slow):
    lines = []
    market = max((q['ts_ns'] for q in tob.values()), default=None)
    lines.append(f'REAL-TIME DASHBOARD   market time {C.ns_to_hhmmss(market) if market else "-"}'
                 f'   messages {n:,}  ({rate:,.0f}/s)' + (f'   SLOW {slow:g} ms/msg' if slow else ''))
    lines.append('lag (messages behind): ' + '   '.join(
        f'{t} {lags.get(t, 0):,}' for t in (C.TOPIC_TOB, C.TOPIC_BARS)))
    lines.append('')
    has_n = any('n_trades' in b for b in bars.values())
    head = (f'{"symbol":<7}{"bid":>10}{"bid sz":>9}{"ask":>10}{"ask sz":>9}{"spread":>8}'
            f'{"quote time":>14}  |{"bar":>7}{"close":>10}{"vwap":>10}{"volume":>10}'
            + (f'{"trades":>8}' if has_n else ''))
    lines.append(head)
    lines.append('-' * len(head))
    for sym in sorted(set(tob) | set(bars)):
        q, b = tob.get(sym, {}), bars.get(sym, {})
        bid, ask = q.get('bid_px'), q.get('ask_px')
        spread = ask - bid if bid is not None and ask is not None else None
        line = (f'{sym:<7}{fmt(bid, "10.2f")}{q.get("bid_sz", 0):>9,}{fmt(ask, "10.2f")}'
                f'{q.get("ask_sz", 0):>9,}{fmt(spread, "8.2f")}'
                f'{(C.ns_to_hhmmss(q["ts_ns"]) if q else "-"):>14}  |'
                f'{b.get("minute", "-"):>7}{fmt(b.get("close"), "10.2f")}'
                f'{fmt(b.get("vwap"), "10.3f")}{b.get("volume", 0):>10,}'
                + (f'{b.get("n_trades", "-"):>8}' if has_n else ''))
        lines.append(line)
    sys.stdout.write('\033[H\033[J' + '\n'.join(lines) + '\n')
    sys.stdout.flush()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--slow', type=float, default=0.0, help='sleep this many ms per message')
    args = ap.parse_args()

    tob_codec, bar_codec = C.AvroCodec(C.TOPIC_TOB), C.AvroCodec(C.TOPIC_BARS)
    group = f'dashboard-{os.getpid()}'
    cons = C.consumer(group, {'enable.auto.commit': True})
    cons.subscribe([C.TOPIC_TOB, C.TOPIC_BARS])
    stop = C.Stop()

    tob, bars = {}, {}
    n, n_last, t_last, t_render = 0, 0, time.time(), 0.0
    rate, lags = 0.0, {}
    try:
        while not stop:
            msg = cons.poll(0.1)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print('consumer error:', msg.error())
                else:
                    if msg.topic() == C.TOPIC_TOB:
                        q = tob_codec.decode(msg)
                        tob[q['symbol']] = q
                    else:
                        b = bar_codec.decode(msg)
                        bars[b['symbol']] = b
                    n += 1
                    if args.slow:
                        time.sleep(args.slow / 1000)
            now = time.time()
            if now - t_render >= 0.5:
                if now - t_last >= 2:
                    rate = (n - n_last) / (now - t_last)
                    n_last, t_last = n, now
                    lags = lag(cons)
                render(tob, bars, n, rate, lags, args.slow)
                t_render = now
    finally:
        cons.close()
        print(f'dashboard stopped (group {group})')


if __name__ == '__main__':
    main()
