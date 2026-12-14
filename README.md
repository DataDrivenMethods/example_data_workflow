# Real-time market data workflow: Kafka demo

One Nasdaq ITCH 5.0 day (30 Oct 2019, six symbols) is replayed into Kafka. Independent services read
from Kafka:

```
                                        ┌─> book_builder ──> md.tob (compacted) ──┐
ITCH files ─> itch_replayer ─> md.events┼─> bar_engine ────> md.bars.1m ──────────┼─> dashboard
            (normalize, Avro)  (log,    │                                         │
                                key =   └─> parquet_sink ──> Parquet files ───────┴─> query.py (DuckDB)
                                symbol)                      + _progress.json         compact.py (end of day)
```

| Script | What it does |
|---|---|
| `setup_topics.py` | Creates the topics, registers the Avro schemas. `--reset` deletes topics, schemas, groups and Parquet output |
| `itch_replayer.py` | ITCH → normalized events (ADD / REDUCE / DELETE / TRADE / STATUS) → `md.events`, keyed by symbol, paced by `--speed` |
| `book_builder.py` | Order books in memory, rebuilt from `md.events` on start; top of book → `md.tob` |
| `bar_engine.py` | One-minute OHLC, volume, VWAP → `md.bars.1m`; event time; no duplicate bars after a restart |
| `parquet_sink.py` | `md.events` → Parquet every 5 s (atomic rename), watermark in `_progress.json` |
| `query.py` | DuckDB over the Parquet files: `status`, `vwap` (checked against the streaming bars), `sql` |
| `compact.py` | End of day: one sorted, de-duplicated file per symbol |
| `dashboard.py` | Terminal view of top of book and latest bar; `--slow` makes it a slow consumer |

Docker runs Kafka 3.9 (single broker), Schema Registry and Redpanda Console; the Python services run on
the host. On Linux, `docker` may need `sudo` (or add yourself to the `docker` group).

## Data

The ITCH files are not in the repository. Download Nasdaq's public sample day
`10302019.NASDAQ_ITCH50.gz` from https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/ (about 9 GB
unpacked), then cut out the six symbols into `data/itch/`:

```bash
gunzip 10302019.NASDAQ_ITCH50.gz
python extract_symbols.py /path/to/10302019.NASDAQ_ITCH50 AAPL AMZN HAS MSFT MU WMT
```

## Setup

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt   # once, Python 3.10+
source .venv/bin/activate
sudo docker compose up -d          # Kafka :9092, Schema Registry :8081, Console :8080
sudo docker compose ps             # wait until kafka and schema-registry are "healthy" (~20 s)
python setup_topics.py --reset
```

Console: http://localhost:8080. In every terminal: `source .venv/bin/activate` in the repository folder.

## The demo

### 1. Start the consumers, then the feed

| Terminal | Command |
|---|---|
| T1 | `python book_builder.py` |
| T2 | `python bar_engine.py` |
| T3 | `python parquet_sink.py` |
| T4 | `python dashboard.py` |
| T5 | `python itch_replayer.py --speed 1` |

`--speed 1` is real time: one market minute per minute. Pre-market orders are sent unpaced first, so the
books are complete at the open. To begin later in the day: `--start 10:00 --speed 1`.

In the Console: `md.events` → Messages shows the decoded events and their partitions; Consumer Groups
shows `book-builder`, `bar-engine`, `parquet-sink` with lag near 0.

### 2. Query today's data while it is written (T6)

```bash
python query.py status
python query.py vwap --start 09:30 --end 09:40     # once the dashboard is past 09:40
python query.py vwap --start 09:40 --end 10:30     # not finished yet: WARNING
python query.py sql "SELECT symbol, count(*) AS n FROM trades GROUP BY 1 ORDER BY 1"
```

`vwap` compares DuckDB over Parquet with the streaming bars (`diff` ≈ 1e-13) and flags windows past the
watermark.

### 3. Kill and restart a service

- Book builder (T1): `Ctrl-C`, restart: it replays `md.events` and goes live again.
- Bar engine (T2): restart: `already published up to ...`, no duplicate bars.
- Sink (T3): `kill -9`, restart: resumes from the last committed offset (at least once; `query.py status`
  reports duplicates, `compact.py` removes them).

### 4. Scale out

Start a second `python book_builder.py`: the group rebalances and the two split the three partitions
(Console → Consumer Groups). Stop one: the other takes all three back.

### 5. Late and slow consumers

- Late: a new `python dashboard.py` mid-day is current at once, because `md.tob` is compacted.
- Slow: `python dashboard.py --slow 20`: its lag grows; the producer and the other groups are unaffected.

### 6. Schema evolution

```bash
python bar_engine.py --schema v2_bad   # n_trades without a default: rejected (HTTP 409)
python bar_engine.py --schema v2       # n_trades with default 0: accepted
```

The dashboard shows the new column without a restart; v1 bars still decode.

### 7. End of day

Needs the whole day replayed (see the quick run below). Then stop the sink and:

```bash
python compact.py
python query.py --source compacted vwap --start 09:30 --end 16:00 --no-bars
```

### 8. Rebuild the archive from the log

```bash
# stop the sink first
rm -rf data/parquet
sudo docker exec rtw-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
     --group parquet-sink --reset-offsets --to-earliest --topic md.events --execute
python parquet_sink.py
```

## Quick run (whole day, unpaced, about 1 minute)

```bash
python setup_topics.py --reset
python book_builder.py & python bar_engine.py & python parquet_sink.py &
python itch_replayer.py --speed 0
python query.py vwap --start 09:30 --end 16:00
kill %1 %2 %3
```

## Reference

- Prices are integers ×10,000. VWAP uses printable trades, no crosses, 09:30 ≤ t < 16:00; windows are
  half-open [start, end).
- Watermark: the minimum over partitions of the last event time written (`_progress.json`).
- Settings: `KAFKA_BOOTSTRAP`, `SCHEMA_REGISTRY`, `ITCH_DIR`.
- Add symbols: `python extract_symbols.py <full-day ITCH file> NVDA TSLA`.

| Problem | Fix |
|---|---|
| `setup_topics.py` waits for Kafka | `sudo docker compose ps`, `sudo docker compose logs kafka` |
| Consumer silent after restart | another copy in the group holds the partitions; released on exit, or 10 s after `kill -9` |
| Start over | `python setup_topics.py --reset` |
| Shut down | `sudo docker compose down` (add `-v` to delete the Kafka data) |
