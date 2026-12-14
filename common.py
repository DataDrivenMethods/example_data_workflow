"""
common.py -- settings and helpers shared by every script in the demo.

Addresses can be overridden with environment variables:
    KAFKA_BOOTSTRAP   (default localhost:9092)
    SCHEMA_REGISTRY   (default http://localhost:8081)
    ITCH_DIR          (default ./data/itch)
"""

from __future__ import annotations

import json
import os
import signal
from datetime import date
from pathlib import Path

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import (MessageField, SerializationContext,
                                           StringDeserializer, StringSerializer)

HERE = Path(__file__).resolve().parent

# ---- addresses ---------------------------------------------------------------
BOOTSTRAP = os.environ.get('KAFKA_BOOTSTRAP', 'localhost:9092')
REGISTRY_URL = os.environ.get('SCHEMA_REGISTRY', 'http://localhost:8081')

# ---- data --------------------------------------------------------------------
ITCH_DIR = Path(os.environ.get('ITCH_DIR', HERE / 'data' / 'itch'))
ITCH_FILE_STEM = '10302019.NASDAQ_ITCH50'          # Nasdaq sample day
TRADE_DATE = date(2019, 10, 30)
PARQUET_ROOT = HERE / 'data' / 'parquet'
EVENTS_DIR = PARQUET_ROOT / 'events' / f'date={TRADE_DATE.isoformat()}'
COMPACTED_DIR = PARQUET_ROOT / 'compacted' / f'date={TRADE_DATE.isoformat()}'
PROGRESS_FILE = PARQUET_ROOT / 'events' / '_progress.json'

# ---- topics ------------------------------------------------------------------
TOPIC_EVENTS = 'md.events'       # normalized events, key = symbol
TOPIC_TOB = 'md.tob'             # top of book, key = symbol, compacted
TOPIC_BARS = 'md.bars.1m'        # one-minute bars, key = symbol
PARTITIONS = 3
SYSTEM_SYMBOL = '_SYSTEM'

# ---- market hours (nanoseconds since midnight ET) ----------------------------
NS_PER_S = 1_000_000_000
NS_PER_MIN = 60 * NS_PER_S
OPEN_NS = (9 * 60 + 30) * NS_PER_MIN
CLOSE_NS = 16 * 60 * NS_PER_MIN
PRICE_SCALE = 10_000             # ITCH prices are integers x 10,000

SCHEMA_DIR = HERE / 'schemas'


def load_schema(name: str) -> str:
    """Avro schema text from schemas/<name>.avsc."""
    return (SCHEMA_DIR / f'{name}.avsc').read_text()


def hhmmss_to_ns(s: str) -> int:
    """'09:30' or '09:30:15' or '09:30:15.25' -> nanoseconds since midnight."""
    parts = s.split(':')
    h, m = int(parts[0]), int(parts[1])
    sec = float(parts[2]) if len(parts) > 2 else 0.0
    return int(round(((h * 60 + m) * 60 + sec) * NS_PER_S))


def ns_to_hhmmss(ns: int, digits: int = 3) -> str:
    """Nanoseconds since midnight -> 'HH:MM:SS.fff'."""
    s, frac = divmod(ns, NS_PER_S)
    h, rem = divmod(s, 3600)
    m, sec = divmod(rem, 60)
    out = f'{h:02d}:{m:02d}:{sec:02d}'
    if digits:
        out += '.' + f'{frac:09d}'[:digits]
    return out


# ---- clients -----------------------------------------------------------------
def registry() -> SchemaRegistryClient:
    return SchemaRegistryClient({'url': REGISTRY_URL})


def producer(extra: dict | None = None) -> Producer:
    conf = {'bootstrap.servers': BOOTSTRAP,
            # same key -> partition hash as the Java clients (murmur2)
            'partitioner': 'murmur2_random',
            'linger.ms': 5,
            'compression.type': 'lz4',
            'enable.idempotence': True}
    conf.update(extra or {})
    return Producer(conf)


def consumer(group_id: str, extra: dict | None = None) -> Consumer:
    """Consumer in group group_id; extra holds librdkafka settings to override."""
    conf = {'bootstrap.servers': BOOTSTRAP,
            'group.id': group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'partition.assignment.strategy': 'range',
            # a consumer that dies without leaving the group holds its partitions
            # until this timeout (Kafka's default is 45 s; shorter for the demo)
            'session.timeout.ms': 10000,
            'heartbeat.interval.ms': 3000}
    conf.update(extra or {})
    return Consumer(conf)


class AvroCodec:
    """Serializer/deserializer pair for one topic's values (keys are strings)."""

    def __init__(self, topic: str, schema_name: str | None = None,
                 auto_register: bool = True):
        sr = registry()
        self.topic = topic
        self.key_ser = StringSerializer('utf_8')
        self.key_de = StringDeserializer('utf_8')
        self.value_ser = (AvroSerializer(sr, load_schema(schema_name),
                                         conf={'auto.register.schemas': auto_register})
                          if schema_name else None)
        self.value_de = AvroDeserializer(sr)       # uses the writer's schema id
        self._ctx_v = SerializationContext(topic, MessageField.VALUE)
        self._ctx_k = SerializationContext(topic, MessageField.KEY)

    def key(self, k: str) -> bytes:
        return self.key_ser(k, self._ctx_k)

    def value(self, v: dict) -> bytes:
        return self.value_ser(v, self._ctx_v)

    def decode(self, msg) -> dict:
        return self.value_de(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))


def produce(p: Producer, topic: str, key: bytes, value: bytes) -> None:
    """Produce, waiting for queue space instead of failing when the buffer is full."""
    while True:
        try:
            p.produce(topic, key=key, value=value)
            return
        except BufferError:
            p.poll(0.05)


def write_json_atomic(path: Path, obj) -> None:
    """Write JSON to a hidden temp file, then rename: readers never see half a file."""
    tmp = path.with_name('.' + path.name + '.tmp')
    tmp.write_text(json.dumps(obj, indent=2))
    os.replace(tmp, path)


class Stop:
    """Turns Ctrl-C / SIGTERM into a flag so loops can finish cleanly."""

    def __init__(self):
        self.stop = False
        signal.signal(signal.SIGINT, self._set)
        signal.signal(signal.SIGTERM, self._set)

    def _set(self, *_):
        if self.stop:                    # second Ctrl-C: exit immediately
            raise KeyboardInterrupt
        self.stop = True

    def __bool__(self):
        return self.stop
