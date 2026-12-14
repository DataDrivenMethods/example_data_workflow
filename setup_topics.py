"""
setup_topics.py -- create the demo's topics and register its Avro schemas.

    python setup_topics.py            create what is missing
    python setup_topics.py --reset    delete topics, schemas, consumer groups and
                                      Parquet output, then create everything again

Topics (3 partitions each, key = symbol, so one symbol's events stay in order):
    md.events    normalized market events     retained (no time limit)
    md.tob       top of book                  compacted: keeps the latest per symbol
    md.bars.1m   one-minute bars              retained
"""

from __future__ import annotations

import argparse
import shutil
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema
from confluent_kafka.schema_registry.error import SchemaRegistryError

import common as C

TOPICS = {
    C.TOPIC_EVENTS: {'retention.ms': '-1'},
    C.TOPIC_TOB: {'cleanup.policy': 'compact',
                  'segment.ms': '60000',              # roll segments every minute ...
                  'min.cleanable.dirty.ratio': '0.01',  # ... and compact them eagerly
                  'delete.retention.ms': '60000'},
    C.TOPIC_BARS: {'retention.ms': '-1'},
}
SCHEMAS = {f'{C.TOPIC_EVENTS}-value': 'market_event',
           f'{C.TOPIC_TOB}-value': 'top_of_book',
           f'{C.TOPIC_BARS}-value': 'bar_v1'}
GROUPS = ['book-builder', 'bar-engine', 'parquet-sink']


def wait_for(fn, what, timeout=60):
    t0 = time.time()
    while True:
        try:
            return fn()
        except Exception as e:                      # noqa: BLE001 (retry anything)
            if time.time() - t0 > timeout:
                raise RuntimeError(f'{what} not reachable: {e}') from e
            time.sleep(2)


def reset(admin: AdminClient, sr) -> None:
    existing = set(admin.list_topics(timeout=10).topics)
    doomed = [t for t in TOPICS if t in existing]
    if doomed:
        for t, f in admin.delete_topics(doomed, operation_timeout=30).items():
            f.result()
            print(f'deleted topic {t}')
    # consumer groups (dashboards use per-run groups and are not listed here)
    groups = [g.group_id for g in admin.list_consumer_groups().result().valid]
    old = [g for g in groups if g in GROUPS or g.startswith('dashboard-')]
    if old:
        for g, f in admin.delete_consumer_groups(old).items():
            try:
                f.result()
                print(f'deleted consumer group {g}')
            except KafkaException as e:
                print(f'could not delete group {g}: {e}')
    for subject in sr.get_subjects():
        if subject in SCHEMAS:
            sr.delete_subject(subject)
            sr.delete_subject(subject, permanent=True)
            print(f'deleted schema subject {subject}')
    if C.PARQUET_ROOT.exists():
        shutil.rmtree(C.PARQUET_ROOT)
        print(f'deleted {C.PARQUET_ROOT}')
    # topic deletion is asynchronous: wait until the names are free
    for _ in range(30):
        if not set(doomed) & set(admin.list_topics(timeout=10).topics):
            break
        time.sleep(1)


def create(admin: AdminClient, sr) -> None:
    existing = set(admin.list_topics(timeout=10).topics)
    new = [NewTopic(t, num_partitions=C.PARTITIONS, replication_factor=1, config=cfg)
           for t, cfg in TOPICS.items() if t not in existing]
    for t, f in (admin.create_topics(new).items() if new else []):
        for attempt in range(20):
            try:
                f.result()
                print(f'created topic {t}')
                break
            except KafkaException as e:
                if 'marked for deletion' in str(e) and attempt < 19:
                    time.sleep(1)
                    f = admin.create_topics([NewTopic(t, num_partitions=C.PARTITIONS,
                                                      replication_factor=1,
                                                      config=TOPICS[t])])[t]
                    continue
                raise
    for t in TOPICS:
        if t in existing:
            print(f'topic {t} exists')

    for subject, name in SCHEMAS.items():
        sid = sr.register_schema(subject, Schema(C.load_schema(name), 'AVRO'))
        sr.set_compatibility(subject_name=subject, level='BACKWARD')
        print(f'schema {subject}: {name}.avsc  id {sid}  compatibility BACKWARD')
    C.PARQUET_ROOT.mkdir(parents=True, exist_ok=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--reset', action='store_true',
                    help='delete topics, schemas, consumer groups and Parquet output first')
    args = ap.parse_args()

    admin = AdminClient({'bootstrap.servers': C.BOOTSTRAP})
    sr = C.registry()
    wait_for(lambda: admin.list_topics(timeout=5), f'Kafka at {C.BOOTSTRAP}')
    wait_for(sr.get_subjects, f'Schema Registry at {C.REGISTRY_URL}')

    if args.reset:
        try:
            reset(admin, sr)
        except SchemaRegistryError as e:
            print(f'schema reset: {e}')
    create(admin, sr)
    print('ready')


if __name__ == '__main__':
    main()
