"""
book_builder.py -- build each symbol's order book from md.events and publish
top of book to md.tob (a compacted topic: Kafka keeps the latest per symbol).

State lives in memory, so on start (and whenever partitions are reassigned)
the builder reads its partitions of md.events FROM THE BEGINNING and rebuilds
the books: the topic is the system of record. While rebuilding it publishes
nothing; once it reaches the end of what was in the topic at start it
publishes every symbol's current quote and then one quote per change.

Run two copies (same consumer group) to see Kafka split the partitions
between them; stop one and the other takes over its partitions.

    python book_builder.py
"""

from __future__ import annotations

import time

from confluent_kafka import OFFSET_BEGINNING, KafkaError

import common as C

GROUP = 'book-builder'


class Book:
    """One symbol's book: price levels per side with incremental best price."""

    __slots__ = ('levels', 'best')

    def __init__(self):
        self.levels = {'BUY': {}, 'SELL': {}}
        self.best = {'BUY': None, 'SELL': None}

    def add(self, side, price, shares):
        lv = self.levels[side]
        lv[price] = lv.get(price, 0) + shares
        b = self.best[side]
        if b is None or (price > b if side == 'BUY' else price < b):
            self.best[side] = price

    def remove(self, side, price, shares):
        lv = self.levels[side]
        left = lv.get(price, 0) - shares
        if left > 0:
            lv[price] = left
            return
        lv.pop(price, None)
        if price == self.best[side]:
            self.best[side] = (max(lv) if side == 'BUY' else min(lv)) if lv else None

    def top(self):
        b, a = self.best['BUY'], self.best['SELL']
        return (b, self.levels['BUY'][b] if b is not None else 0,
                a, self.levels['SELL'][a] if a is not None else 0)


class Builder:
    def __init__(self):
        self.books: dict[str, Book] = {}
        self.orders: dict[int, list] = {}       # order_id -> [symbol, side, price, shares]
        self.last_top: dict[str, tuple] = {}
        self.last_seen: dict[str, tuple] = {}   # symbol -> (ts_ns, seq) of last event

    def apply(self, ev) -> str | None:
        """Apply one event; return the symbol if its top of book may have changed."""
        t, sym = ev['type'], ev['symbol']
        if t == 'ADD':
            self.orders[ev['order_id']] = [sym, ev['side'], ev['price'], ev['shares']]
            self.books.setdefault(sym, Book()).add(ev['side'], ev['price'], ev['shares'])
        elif t in ('REDUCE', 'DELETE'):
            o = self.orders.get(ev['order_id'])
            if o is None:
                return None
            n = o[3] if t == 'DELETE' else min(ev['shares'], o[3])
            self.books[o[0]].remove(o[1], o[2], n)
            o[3] -= n
            if o[3] <= 0:
                del self.orders[ev['order_id']]
        else:
            return None
        self.last_seen[sym] = (ev['ts_ns'], ev['seq'])
        return sym

    def quote(self, sym):
        b, bs, a, as_ = self.books[sym].top()
        ts, seq = self.last_seen[sym]
        return {'symbol': sym, 'ts_ns': ts, 'seq': seq,
                'bid_px': b / C.PRICE_SCALE if b is not None else None, 'bid_sz': bs,
                'ask_px': a / C.PRICE_SCALE if a is not None else None, 'ask_sz': as_}


def main() -> None:
    events = C.AvroCodec(C.TOPIC_EVENTS)
    tob = C.AvroCodec(C.TOPIC_TOB, 'top_of_book')
    prod = C.producer()
    cons = C.consumer(GROUP)
    stop = C.Stop()

    state = {'builder': Builder(), 'targets': {}, 'live': False}

    def on_assign(c, partitions):
        # rebuild from the start of every assigned partition
        state['builder'] = Builder()
        state['targets'] = {}
        for p in partitions:
            lo, hi = c.get_watermark_offsets(p, timeout=10)
            if hi > lo:
                state['targets'][p.partition] = hi - 1   # last offset present at start
            p.offset = OFFSET_BEGINNING
        state['live'] = not state['targets']
        c.assign(partitions)
        print(f'assigned partitions {[p.partition for p in partitions]}: rebuilding '
              f'from the beginning ({sum(state["targets"].values()) + len(state["targets"]):,} '
              'events to replay)', flush=True)

    def on_revoke(c, partitions):
        print(f'revoked partitions {[p.partition for p in partitions]}', flush=True)

    cons.subscribe([C.TOPIC_EVENTS], on_assign=on_assign, on_revoke=on_revoke)

    def publish(sym):
        q = state['builder'].quote(sym)
        key = (q['bid_px'], q['bid_sz'], q['ask_px'], q['ask_sz'])
        if state['builder'].last_top.get(sym) != key:
            state['builder'].last_top[sym] = key
            C.produce(prod, C.TOPIC_TOB, tob.key(sym), tob.value(q))

    n = 0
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
            sym = state['builder'].apply(ev)
            n += 1
            if state['live']:
                if sym:
                    publish(sym)
            else:
                tgt = state['targets']
                if msg.partition() in tgt and msg.offset() >= tgt[msg.partition()]:
                    del tgt[msg.partition()]
                if not tgt:
                    state['live'] = True
                    for s in state['builder'].books:
                        publish(s)
                    print(f'caught up at {C.ns_to_hhmmss(ev["ts_ns"])}: '
                          f'{len(state["builder"].books)} books, '
                          f'{len(state["builder"].orders):,} open orders; now live', flush=True)
            if time.time() - t_report >= 5:
                b = state['builder']
                tops = '  '.join(
                    f'{s} {q[0]/C.PRICE_SCALE:.2f}/{q[2]/C.PRICE_SCALE:.2f}'
                    for s in sorted(b.books)
                    if (q := b.books[s].top())[0] is not None and q[2] is not None)
                print(f'{C.ns_to_hhmmss(ev["ts_ns"], 0)}  events {n:>10,}  '
                      f'{"live" if state["live"] else "rebuilding"}  {tops}', flush=True)
                t_report = time.time()
    finally:
        prod.flush(10)
        cons.close()
        print('book builder stopped')


if __name__ == '__main__':
    main()
