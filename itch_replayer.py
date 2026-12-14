"""
itch_replayer.py -- replay a Nasdaq ITCH 5.0 day into Kafka, paced in real time.

Reads the per-symbol ITCH extracts in data/itch/, merges them in timestamp
order, normalizes each message (itch.py) and publishes the events to md.events
with the symbol as key, so all events of one symbol land in one partition in
order.

Pacing: from --start on, an event with ITCH time t is published at wall-clock
time  start_wall + (t - start) / speed.  Events before --start (pre-market
orders that are still on the book at the open) are published as fast as
possible, so the book is complete when paced replay begins.

    python itch_replayer.py                        # 09:30 onward in real time
    python itch_replayer.py --speed 2              # twice real time
    python itch_replayer.py --start 10:00 --end 10:30
    python itch_replayer.py --speed 0              # no pacing: as fast as possible
    python itch_replayer.py --symbols AAPL MSFT
"""

from __future__ import annotations

import argparse
import time

import common as C
import itch


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--speed', type=float, default=1.0,
                    help='replay speed: 1 = real time, 2 = twice as fast, 0 = no pacing (default 1)')
    ap.add_argument('--start', default='09:30', help='market time where pacing starts (default 09:30)')
    ap.add_argument('--end', default=None, help='market time to stop (default: end of file)')
    ap.add_argument('--symbols', nargs='*', default=None, help='subset of symbols (default: all extracts)')
    ap.add_argument('--itch-dir', default=str(C.ITCH_DIR), help=f'ITCH extracts (default {C.ITCH_DIR})')
    args = ap.parse_args()

    files = itch.symbol_files(args.itch_dir, args.symbols, C.ITCH_FILE_STEM)
    start_ns = C.hhmmss_to_ns(args.start)
    end_ns = C.hhmmss_to_ns(args.end) if args.end else None
    print('replaying', ', '.join(p.name.split('.')[2] for p in files))
    print(f'pacing from {args.start} at '
          f'{"no pacing" if args.speed <= 0 else f"{args.speed:g}x"}'
          + (f', stopping at {args.end}' if args.end else ''))

    codec = C.AvroCodec(C.TOPIC_EVENTS, 'market_event')
    prod = C.producer()
    norm = itch.Normalizer()
    stop = C.Stop()

    sent = 0
    wall0 = None                       # wall clock when paced replay began
    last_report = time.time()
    sent_at_report = 0
    behind = 0.0
    last_ts = 0
    try:
        for ts, mtype, msg in itch.merged_messages(files):
            if stop or (end_ns is not None and ts >= end_ns):
                break
            if args.speed > 0 and ts >= start_ns:
                if wall0 is None:
                    wall0 = time.perf_counter()
                    print(f'{C.ns_to_hhmmss(ts, 0)}  paced replay begins '
                          f'({sent:,} pre-start events sent)')
                due = wall0 + (ts - start_ns) / C.NS_PER_S / args.speed
                wait = due - time.perf_counter()
                if wait > 0.001:
                    # sleep in short steps so Ctrl-C and producer callbacks stay responsive
                    while wait > 0 and not stop:
                        time.sleep(min(wait, 0.2))
                        prod.poll(0)
                        wait = due - time.perf_counter()
                    behind = 0.0
                else:
                    behind = -wait
            for ev in norm.normalize(ts, mtype, msg):
                C.produce(prod, C.TOPIC_EVENTS, codec.key(ev['symbol']), codec.value(ev))
                sent += 1
            last_ts = ts
            prod.poll(0)

            now = time.time()
            if now - last_report >= 2.0:
                rate = (sent - sent_at_report) / (now - last_report)
                print(f'{C.ns_to_hhmmss(ts, 0)}  sent {sent:>10,}  {rate:>8,.0f} ev/s'
                      + (f'  behind schedule {behind:5.2f} s' if behind > 0.5 else ''),
                      flush=True)
                last_report, sent_at_report = now, sent
    finally:
        print('flushing producer ...')
        prod.flush(30)
        print(f'done: {sent:,} events, last market time {C.ns_to_hhmmss(last_ts)}')


if __name__ == '__main__':
    main()
