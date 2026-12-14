"""
itch.py -- read Nasdaq TotalView-ITCH 5.0 files and normalize the messages.

File format (Nasdaq's flat-file samples and the per-symbol extracts):
    [2-byte big-endian length][message of that length] ...
Every message starts with
    type (1 byte) | stock_locate (2) | tracking_number (2) | timestamp (6, ns since midnight)

Normalization turns ITCH's message types into five event types:

    ITCH                         normalized event(s)
    A, F  add order              ADD     order_id, side, price, shares
    E     executed               REDUCE  order_id, shares     + TRADE at the order's price
    C     executed with price    REDUCE  order_id, shares     + TRADE at the given price
    X     cancel (partial)       REDUCE  order_id, shares
    D     delete                 DELETE  order_id
    U     replace                DELETE  old order_id         + ADD new order_id (same side)
    P     hidden-order trade     TRADE
    Q     cross (auction) trade  TRADE   trade_kind 'Q'
    H     trading action         STATUS  symbol, trading state
    S     system event           STATUS  symbol '_SYSTEM'

Prices stay in ITCH units (integer x 10,000). Messages not needed downstream
(R, Y, L, I, ...) produce no events; R is used for the locate -> symbol map.
"""

from __future__ import annotations

import heapq
import struct
from pathlib import Path
from typing import Iterator

SYSTEM_SYMBOL = '_SYSTEM'

# Body formats after the type byte: locate H, tracking H, timestamp as H + I.
_HDR = '>HHHI'
FMT = {
    'S': struct.Struct(_HDR + 'c'),                 # event code
    'R': struct.Struct(_HDR + '8s'),                # stock (rest ignored)
    'H': struct.Struct(_HDR + '8sc'),               # stock, trading state
    'A': struct.Struct(_HDR + 'QcI8sI'),            # ref, side, shares, stock, price
    'F': struct.Struct(_HDR + 'QcI8sI'),            # as A (+ attribution, ignored)
    'E': struct.Struct(_HDR + 'QIQ'),               # ref, executed shares, match
    'C': struct.Struct(_HDR + 'QIQcI'),             # ref, shares, match, printable, price
    'X': struct.Struct(_HDR + 'QI'),                # ref, cancelled shares
    'D': struct.Struct(_HDR + 'Q'),                 # ref
    'U': struct.Struct(_HDR + 'QQII'),              # old ref, new ref, shares, price
    'P': struct.Struct(_HDR + 'QcI8sIQ'),           # ref, side, shares, stock, price, match
    'Q': struct.Struct(_HDR + 'Q8sIQc'),            # shares, stock, price, match, cross type
}

SYSTEM_EVENTS = {b'O': 'START_OF_MESSAGES', b'S': 'START_OF_SYSTEM_HOURS',
                 b'Q': 'START_OF_MARKET_HOURS', b'M': 'END_OF_MARKET_HOURS',
                 b'E': 'END_OF_SYSTEM_HOURS', b'C': 'END_OF_MESSAGES'}
TRADING_STATES = {b'H': 'HALTED', b'P': 'PAUSED', b'Q': 'QUOTATION_ONLY', b'T': 'TRADING'}
SIDES = {b'B': 'BUY', b'S': 'SELL'}

EVENT_FIELDS = ('seq', 'ts_ns', 'symbol', 'type', 'order_id', 'side', 'price', 'shares',
                'trade_kind', 'printable', 'status', 'src')


def read_messages(path: Path) -> Iterator[tuple[int, str, bytes]]:
    """Yield (timestamp_ns, type, message_bytes) from one length-prefixed ITCH file."""
    data = Path(path).read_bytes()
    i, n = 0, len(data)
    while i + 2 <= n:
        length = (data[i] << 8) | data[i + 1]
        msg = data[i + 2:i + 2 + length]
        i += 2 + length
        ts = (int.from_bytes(msg[5:7], 'big') << 32) | int.from_bytes(msg[7:11], 'big')
        yield ts, chr(msg[0]), msg


def merged_messages(paths: list[Path]) -> Iterator[tuple[int, str, bytes]]:
    """Merge several per-symbol files into one stream in timestamp order.

    Ties keep file order; messages within one file keep their original order."""
    return heapq.merge(*(read_messages(p) for p in paths), key=lambda m: m[0])


def _sym(b: bytes) -> str:
    return b.decode('ascii').strip()


class Normalizer:
    """Stateful ITCH -> normalized-event converter.

    State: stock_locate -> symbol (from R messages) and the open orders
    (order_id -> [symbol, side, price, shares]), needed because E, X, D and U
    messages refer to an order without repeating its symbol, side or price."""

    def __init__(self, symbols: set[str] | None = None):
        self.symbols = symbols              # None: keep all
        self.locate: dict[int, str] = {}
        self.orders: dict[int, list] = {}
        self.seq = 0
        self._system_seen: set[tuple[int, bytes]] = set()
        self.unknown_refs = 0

    def _event(self, ts, symbol, etype, src, **kw) -> dict:
        self.seq += 1
        ev = dict.fromkeys(EVENT_FIELDS)
        ev.update(seq=self.seq, ts_ns=ts, symbol=symbol, type=etype, src=src)
        ev.update(kw)
        return ev

    def _wanted(self, symbol: str) -> bool:
        return self.symbols is None or symbol in self.symbols

    def normalize(self, ts: int, t: str, msg: bytes) -> list[dict]:
        f = FMT.get(t)
        if f is None:
            return []
        v = f.unpack_from(msg, 1)
        locate = v[0]

        if t == 'R':
            self.locate[locate] = _sym(v[4])
            return []

        if t == 'S':
            key = (ts, v[4])                 # each per-symbol file repeats the S events
            if key in self._system_seen:
                return []
            self._system_seen.add(key)
            return [self._event(ts, SYSTEM_SYMBOL, 'STATUS', 'S',
                                status=SYSTEM_EVENTS.get(v[4], v[4].decode()))]

        if t == 'H':
            sym = _sym(v[4])
            if not self._wanted(sym):
                return []
            return [self._event(ts, sym, 'STATUS', 'H',
                                status=TRADING_STATES.get(v[5], v[5].decode()))]

        if t in ('A', 'F'):
            ref, side, shares, stock, price = v[4:9]
            sym = _sym(stock)
            if not self._wanted(sym):
                return []
            side = SIDES[side]
            self.orders[ref] = [sym, side, price, shares]
            return [self._event(ts, sym, 'ADD', t, order_id=ref, side=side,
                                price=price, shares=shares)]

        if t in ('E', 'C', 'X'):
            ref, shares = v[4], v[5]
            o = self.orders.get(ref)
            if o is None:
                self.unknown_refs += 1
                return []
            sym, side, oprice, _ = o
            o[3] -= shares
            if o[3] <= 0:
                del self.orders[ref]
            out = [self._event(ts, sym, 'REDUCE', t, order_id=ref, side=side, shares=shares)]
            if t == 'E':
                out.append(self._event(ts, sym, 'TRADE', t, side=side, price=oprice,
                                       shares=shares, trade_kind='E', printable=True))
            elif t == 'C':
                out.append(self._event(ts, sym, 'TRADE', t, side=side, price=v[8],
                                       shares=shares, trade_kind='C',
                                       printable=(v[7] == b'Y')))
            return out

        if t == 'D':
            ref = v[4]
            o = self.orders.pop(ref, None)
            if o is None:
                self.unknown_refs += 1
                return []
            return [self._event(ts, o[0], 'DELETE', t, order_id=ref, side=o[1])]

        if t == 'U':
            old, new, shares, price = v[4:8]
            o = self.orders.pop(old, None)
            if o is None:
                self.unknown_refs += 1
                return []
            sym, side = o[0], o[1]
            self.orders[new] = [sym, side, price, shares]
            return [self._event(ts, sym, 'DELETE', t, order_id=old, side=side),
                    self._event(ts, sym, 'ADD', t, order_id=new, side=side,
                                price=price, shares=shares)]

        if t == 'P':
            _, side, shares, stock, price, _ = v[4:10]
            sym = _sym(stock)
            if not self._wanted(sym):
                return []
            return [self._event(ts, sym, 'TRADE', t, side=SIDES.get(side), price=price,
                                shares=shares, trade_kind='P', printable=True)]

        if t == 'Q':
            shares, stock, price, _, cross_type = v[4:9]
            sym = _sym(stock)
            if not self._wanted(sym) or shares == 0:
                return []
            return [self._event(ts, sym, 'TRADE', t, price=price, shares=shares,
                                trade_kind='Q', printable=True,
                                status=f'CROSS_{cross_type.decode()}')]
        return []


def symbol_files(itch_dir: Path, symbols: list[str] | None, stem: str) -> list[Path]:
    """Per-symbol files <stem>.<SYMBOL>.itch50 in itch_dir (all of them if symbols is None)."""
    if symbols:
        files = [Path(itch_dir) / f'{stem}.{s}.itch50' for s in symbols]
        missing = [str(p) for p in files if not p.exists()]
        if missing:
            raise FileNotFoundError('missing ITCH extracts: ' + ', '.join(missing))
        return files
    files = sorted(Path(itch_dir).glob(f'{stem}.*.itch50'))
    if not files:
        raise FileNotFoundError(f'no {stem}.*.itch50 files in {itch_dir}')
    return files
