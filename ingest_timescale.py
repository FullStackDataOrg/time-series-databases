"""
ingest_timescale.py — Project 04: Time Series Databases
Fullstack Data — Kenneth

Responsibility:
  Load data/sensors.parquet into TimescaleDB as a hypertable.
  Set up a continuous aggregate for hourly rollups.
  Set up a retention policy (30 days).
  Report ingest throughput and chunk distribution.

What this script does in order:
  1. Connect to TimescaleDB and enable the timescaledb extension
  2. Drop and recreate the sensor_readings table
  3. Convert it to a hypertable partitioned by 'ts' in 1-hour chunks
  4. Create a continuous aggregate: sensor_readings_hourly
  5. Create a 30-day retention policy
  6. Bulk load data/sensors.parquet using COPY via StringIO
  7. Report: row count, chunk count, chunk size distribution, ingest duration

Key concepts demonstrated:
  HYPERTABLE  — TimescaleDB partitions the table into time chunks automatically.
                Queries with time predicates only scan the relevant chunks.
                chunk_time_interval = '1 hour' means each chunk covers 1 hour
                of data across all devices.

  CONTINUOUS AGGREGATE — A materialised view that recomputes incrementally.
                         sensor_readings_hourly pre-computes hourly averages
                         per device. Query 4 in benchmark_queries.py reads
                         from this view instead of aggregating 18M raw rows.

  RETENTION POLICY — chunk_time_interval + drop_chunks after 30 days.
                     Old chunks are dropped at the chunk boundary — O(1) delete,
                     not O(n) DELETE FROM WHERE ts < cutoff.

RAM note:
  COPY loads in batches. 100k rows per batch keeps peak memory well inside 15GB.

Run after: python generate_sensor.py
Run before: python benchmark_queries.py
"""

import io
import os
import time

import pandas as pd
import psycopg2
from tabulate import tabulate

# ── Config ────────────────────────────────────────────────────────────────────

TIMESCALE = {
    "host":             "localhost",
    "port":             5433,
    "dbname":           "postgres",
    "user":             "postgres",
    "password":         "engineer",
    "connect_timeout":  10,
}

INPUT_PATH  = "data/sensors.parquet"
BATCH_SIZE  = 100_000     # rows per COPY batch
CHUNK_INTERVAL = "1 hour" # hypertable chunk size

# ── SQL ───────────────────────────────────────────────────────────────────────

ENABLE_EXTENSION = "CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;"

DROP_TABLE = "DROP TABLE IF EXISTS sensor_readings CASCADE;"

CREATE_TABLE = """
CREATE TABLE sensor_readings (
    device_id   TEXT        NOT NULL,
    ts          TIMESTAMPTZ NOT NULL,
    temperature FLOAT       NOT NULL,
    humidity    FLOAT       NOT NULL,
    pressure    FLOAT       NOT NULL,
    battery_pct FLOAT       NOT NULL,
    is_anomaly  BOOLEAN     NOT NULL
);
"""

CREATE_HYPERTABLE = """
SELECT create_hypertable(
    'sensor_readings',
    'ts',
    chunk_time_interval => INTERVAL '1 hour',
    if_not_exists => TRUE
);
"""

CREATE_CONTINUOUS_AGGREGATE = """
CREATE MATERIALIZED VIEW sensor_readings_hourly
WITH (timescaledb.continuous) AS
SELECT
    device_id,
    time_bucket('1 hour', ts)   AS bucket,
    AVG(temperature)            AS avg_temperature,
    AVG(humidity)               AS avg_humidity,
    AVG(pressure)               AS avg_pressure,
    MIN(battery_pct)            AS min_battery,
    COUNT(*)                    AS reading_count
FROM sensor_readings
GROUP BY device_id, bucket
WITH NO DATA;
"""

REFRESH_CONTINUOUS_AGGREGATE = """
CALL refresh_continuous_aggregate(
    'sensor_readings_hourly',
    NULL,
    NULL
);
"""

ADD_RETENTION_POLICY = """
SELECT add_retention_policy(
    'sensor_readings',
    INTERVAL '30 days',
    if_not_exists => TRUE
);
"""

# ── Helpers ───────────────────────────────────────────────────────────────────

def section(title: str):
    print(f"\n{'─' * 60}")
    print(f"  {title}")
    print(f"{'─' * 60}\n")


def get_conn(config: dict):
    conn = psycopg2.connect(**config)
    conn.autocommit = True
    return conn


def copy_batch(conn, df_batch: pd.DataFrame):
    """
    Bulk load a DataFrame batch into sensor_readings using COPY FROM STDIN.
    COPY is significantly faster than executemany INSERT for large datasets.
    """
    buf = io.StringIO()
    df_batch.to_csv(buf, index=False, header=False)
    buf.seek(0)
    with conn.cursor() as cur:
        cur.copy_expert(
            "COPY sensor_readings (device_id, ts, temperature, humidity, "
            "pressure, battery_pct, is_anomaly) FROM STDIN WITH CSV",
            buf
        )


def chunk_report(conn) -> list[dict]:
    """Query TimescaleDB chunk metadata for observability."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT
                chunk_name,
                range_start,
                range_end,
                pg_size_pretty(
                    pg_total_relation_size(format('%I.%I', chunk_schema, chunk_name))
                ) AS chunk_size
            FROM timescaledb_information.chunks
            WHERE hypertable_name = 'sensor_readings'
            ORDER BY range_start
            LIMIT 10;
        """)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    print("\n" + "═" * 60)
    print("  PROJECT 04 — TIME SERIES  |  ingest_timescale.py")
    print("  Fullstack Data — Kenneth")
    print("═" * 60)

    if not os.path.exists(INPUT_PATH):
        print(f"\n  ✗  {INPUT_PATH} not found. Run generate_sensor.py first.\n")
        raise SystemExit(1)

    # ── Connect ───────────────────────────────────────────────────────────────
    section("STEP 1 — CONNECT")
    print(f"  Connecting to TimescaleDB on port {TIMESCALE['port']} …")
    conn = get_conn(TIMESCALE)
    print(f"  ✓  Connected")

    # ── Schema setup ─────────────────────────────────────────────────────────
    section("STEP 2 — SCHEMA SETUP")

    print(f"  Enabling timescaledb extension …")
    with conn.cursor() as cur:
        cur.execute(ENABLE_EXTENSION)
    print(f"  ✓  Extension enabled")

    print(f"  Dropping existing table …")
    with conn.cursor() as cur:
        cur.execute(DROP_TABLE)
    print(f"  ✓  Dropped")

    print(f"  Creating sensor_readings table …")
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLE)
    print(f"  ✓  Table created")

    print(f"  Converting to hypertable (chunk_interval = {CHUNK_INTERVAL}) …")
    with conn.cursor() as cur:
        cur.execute(CREATE_HYPERTABLE)
    print(f"  ✓  Hypertable created")

    print(f"  Creating continuous aggregate: sensor_readings_hourly …")
    with conn.cursor() as cur:
        cur.execute(CREATE_CONTINUOUS_AGGREGATE)
    print(f"  ✓  Continuous aggregate created")

    print(f"  Adding 30-day retention policy …")
    with conn.cursor() as cur:
        cur.execute(ADD_RETENTION_POLICY)
    print(f"  ✓  Retention policy added")

    # ── Ingest ────────────────────────────────────────────────────────────────
    section("STEP 3 — INGEST")
    print(f"  Loading {INPUT_PATH} …")

    df = pd.read_parquet(INPUT_PATH)
    total_rows   = len(df)
    total_batches = (total_rows + BATCH_SIZE - 1) // BATCH_SIZE

    print(f"  Rows to load:  {total_rows:,}")
    print(f"  Batch size:    {BATCH_SIZE:,}")
    print(f"  Batches:       {total_batches}\n")

    t_ingest_start = time.time()
    rows_loaded    = 0

    for batch_num in range(total_batches):
        start_idx = batch_num * BATCH_SIZE
        end_idx   = min(start_idx + BATCH_SIZE, total_rows)
        batch     = df.iloc[start_idx:end_idx]

        copy_batch(conn, batch)
        rows_loaded += len(batch)

        elapsed = time.time() - t_ingest_start
        rate    = rows_loaded / elapsed if elapsed > 0 else 0
        pct     = rows_loaded / total_rows * 100
        print(f"  Batch {batch_num+1:>4}/{total_batches}  |  "
              f"{rows_loaded:>12,} rows  ({pct:5.1f}%)  |  "
              f"{rate:>10,.0f} rows/s")

    t_ingest_end = time.time()
    ingest_duration = t_ingest_end - t_ingest_start

    print(f"\n  ✓  Ingest complete in {ingest_duration:.1f}s")
    print(f"  ✓  Throughput: {total_rows / ingest_duration:,.0f} rows/s")

    # ── Verify row count ──────────────────────────────────────────────────────
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM sensor_readings;")
        db_count = cur.fetchone()[0]
    print(f"  ✓  Rows in DB: {db_count:,}  (expected: {total_rows:,})  "
          f"{'✓ match' if db_count == total_rows else '✗ MISMATCH'}")

    # ── Refresh continuous aggregate ──────────────────────────────────────────
    section("STEP 4 — REFRESH CONTINUOUS AGGREGATE")
    print(f"  Refreshing sensor_readings_hourly …")
    print(f"  (This may take 30–60s on 18M rows)\n")
    t_refresh_start = time.time()
    with conn.cursor() as cur:
        cur.execute(REFRESH_CONTINUOUS_AGGREGATE)
    refresh_duration = time.time() - t_refresh_start
    print(f"  ✓  Refresh complete in {refresh_duration:.1f}s")

    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM sensor_readings_hourly;")
        agg_rows = cur.fetchone()[0]
    print(f"  ✓  Hourly aggregate rows: {agg_rows:,}")

    # ── Chunk report ──────────────────────────────────────────────────────────
    section("STEP 5 — HYPERTABLE CHUNK REPORT  (first 10 chunks)")
    chunks = chunk_report(conn)
    if chunks:
        print(tabulate(chunks, headers="keys", tablefmt="rounded_outline"))
        with conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*)
                FROM timescaledb_information.chunks
                WHERE hypertable_name = 'sensor_readings';
            """)
            total_chunks = cur.fetchone()[0]
        print(f"\n  Total chunks: {total_chunks}")
        print(f"  Each chunk covers {CHUNK_INTERVAL} of data across all 30 devices.")
        print(f"  A query for device_001 in the last 24h touches 24 chunks max,")
        print(f"  not all {total_chunks}. That is the hypertable advantage.")
    else:
        print("  No chunk metadata available yet.")

    # ── Summary ───────────────────────────────────────────────────────────────
    section("INGEST SUMMARY")
    summary = [
        {"metric": "Rows loaded",             "value": f"{db_count:,}"},
        {"metric": "Ingest duration",         "value": f"{ingest_duration:.1f}s"},
        {"metric": "Ingest throughput",       "value": f"{total_rows / ingest_duration:,.0f} rows/s"},
        {"metric": "Continuous agg rows",     "value": f"{agg_rows:,}"},
        {"metric": "CA refresh duration",     "value": f"{refresh_duration:.1f}s"},
        {"metric": "Chunk interval",          "value": CHUNK_INTERVAL},
        {"metric": "Retention policy",        "value": "30 days"},
    ]
    print(tabulate(summary, headers="keys", tablefmt="rounded_outline"))
    print(f"\n  Next step: python ingest_influx.py\n")

    conn.close()


if __name__ == "__main__":
    main()