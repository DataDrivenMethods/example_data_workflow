"""
extract_symbols.py -- cut per-symbol ITCH files out of a full-day Nasdaq file.

The demo replays small per-symbol extracts (data/itch/<stem>.<SYMBOL>.itch50),
in the same length-prefixed format as the full file. This script makes them
from a full day, e.g. Nasdaq's public sample 10302019.NASDAQ_ITCH50
(https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/). Each extract keeps all system
events (S) plus every message whose stock_locate is the symbol's.

    python extract_symbols.py /path/to/10302019.NASDAQ_ITCH50 AAPL MSFT MU

A full day is about 9 GB and 400 million messages; one pass takes a while in
Python (progress is printed).
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import common as C


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('itch_file')
    ap.add_argument('symbols', nargs='+')
    ap.add_argument('--out-dir', default=str(C.ITCH_DIR))
    ap.add_argument('--max-bytes', type=int, default=None, help='stop after this many bytes (testing)')
    args = ap.parse_args()

    src = Path(args.itch_file)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = src.name
    wanted = {s.upper() for s in args.symbols}
    outs = {}
    for s in wanted:
        target = out_dir / f'{stem}.{s}.itch50'
        if target.is_symlink():      # never write through a link into another program's cache
            target.unlink()
        outs[s] = open(target, 'wb')
    locate: dict[int, str] = {}
    total = src.stat().st_size if args.max_bytes is None else min(args.max_bytes, src.stat().st_size)

    t0, done, n = time.time(), 0, 0
    chunk_size = 64 << 20
    with open(src, 'rb') as f:
        buf = b''
        while done < total:
            data = f.read(chunk_size)
            if not data:
                break
            buf += data
            i, m = 0, len(buf)
            while i + 2 <= m:
                length = (buf[i] << 8) | buf[i + 1]
                if i + 2 + length > m:
                    break
                mtype = buf[i + 2]
                if mtype == 0x53:                                    # 'S': every file
                    rec = buf[i:i + 2 + length]
                    for o in outs.values():
                        o.write(rec)
                else:
                    loc = (buf[i + 3] << 8) | buf[i + 4]
                    if mtype == 0x52:                                # 'R': directory
                        sym = buf[i + 13:i + 21].decode('ascii').strip()
                        if sym in wanted:
                            locate[loc] = sym
                    sym = locate.get(loc)
                    if sym is not None:
                        outs[sym].write(buf[i:i + 2 + length])
                i += 2 + length
                n += 1
            done += i
            buf = buf[i:]
            rate = done / max(time.time() - t0, 1e-9) / 1e6
            print(f'\r{done / 1e9:6.2f} / {total / 1e9:.2f} GB  {n:,} messages  {rate:5.1f} MB/s',
                  end='', flush=True)
            if args.max_bytes is not None and done >= args.max_bytes:
                break
    for o in outs.values():
        o.close()
    print()
    missing = wanted - set(locate.values())
    if missing:
        print('not found in the stock directory:', ', '.join(sorted(missing)))
    for s in sorted(wanted):
        p = out_dir / f'{stem}.{s}.itch50'
        print(f'{p}  {p.stat().st_size / 1e6:.1f} MB')


if __name__ == '__main__':
    main()
