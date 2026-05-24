"""
ingest_influx.py — Project 04: Time Series Databases
Fullstack Data — Kenneth

Responsibility:
  Load data/sensors.parquet into InfluxDB using the line protocol write API.
  Report ingest throughput and verify row count via Flux query.

InfluxDB data model — critical to understand before querying:
  MEASUREMENT  — the table equivalent. We use: "sensor_readings"
  TAGS         — indexed string metadata. We use: device_id
                 Tags are stored in an inverted index — filtering by tag
                 is a fast index lookup, not a scan.
  FIELDS       — the actual numeric/boolean values. We use:
                 temperature, humidity, pressure, battery_pct, is_anomaly
                 Fields are NOT indexed — filtering on field values is a scan.
  TIMESTAMP    — nanosecond precision UTC. The primary axis for all queries.

The tag vs field distinction is the most common InfluxDB mistake in production:
  - device_id as a TAG  → fast: WHERE device_id = 'sensor_001'
  - device_id as a FIELD → slow: requires a full measurement scan

Line protocol format:
  measurement,tag_key=tag_value field_key=field_value timestamp_ns
  sensor_readings,device_id=sensor_001 temperature=22.3,humidity=55.1 1700000000000000000

Batch strategy:
  InfluxDB client accepts batch writes. 10k points per batch is the sweet spot
  for throughput vs memory on 15GB RAM. At 18.1M rows this is 1,814 batches.

Run after: python generate_sensor.py
Run before: python benchmark_queries.py
"""

import os
import time

import pandas as pd
from influxdb_client import InfluxDBClient, WriteOptions
from influxdb_client.client.write_api import SYNCHRONOUS
from tabulate import tabulate

# ── Config ────────────────────────────────────────────────────────────────────

INFLUX_URL    = "http://localhost:8086"
INFLUX_TOKEN  = ""          # filled from InfluxDB init — see note below
INFLUX_ORG    = "fullstackdata"
INFLUX_BUCKET = "sensors"
MEASUREMENT   = "sensor_readings"

INPUT_PATH  = "data/sensors.parquet"
BATCH_SIZE  = 10_000     # points per write batch

# ── Token note ────────────────────────────────────────────────────────────────
# On first run, InfluxDB generates an operator token during container init.
# Retrieve it with:
#   docker exec influxdb influx auth list --user engineer --hide-headers \
#     | awk '{print $4}'
# Paste the token into INFLUX_TOKEN above, or set it as an env var:
#   export INFLUX_TOKEN="your-token-here"
# The script reads os.environ.get("INFLUX_TOKEN") as a fallback.


# ── Helpers ───────────────────────────────────────────────────────────────────

def section(title: str):
    print(f"\n{'─' * 60}")
    print(f"  {title}")
    print(f"{'─' * 60}\n")


def df_to_line_protocol(df_batch: pd.DataFrame) -> list[str]:
    """
    Convert a DataFrame batch to InfluxDB line protocol strings.

    Format: measurement,tag=value field=value timestamp_ns

    device_id → TAG   (indexed, used in WHERE clauses)
    temperature, humidity, pressure, battery_pct, is_anomaly → FIELDS
    ts → TIMESTAMP (converted to nanoseconds)
    """
    lines = []
    for row in df_batch.itertuples(index=False):
        ts_ns = int(pd.Timestamp(row.ts).timestamp() * 1_000_000_000)

        # is_anomaly must be written as boolean literal for InfluxDB
        anomaly = "true" if row.is_anomaly else "false"

        line = (
            f"{MEASUREMENT},"
            f"device_id={row.device_id} "
            f"temperature={row.temperature},"
            f"humidity={row.humidity},"
            f"pressure={row.pressure},"
            f"battery_pct={row.battery_pct},"
            f"is_anomaly={anomaly} "
            f"{ts_ns}"
        )
        lines.append(line)
    return lines


def get_token() -> str:
    token = INFLUX_TOKEN or os.environ.get("INFLUX_TOKEN", "")
    if not token:
        print("\n  ✗  INFLUX_TOKEN not set.")
        print("     Retrieve it with:")
        print("     docker exec influxdb influx auth list --user engineer "
              "--hide-headers | awk '{print $4}'")
        print("     Then set: export INFLUX_TOKEN='your-token'\n")
        raise SystemExit(1)
    return token


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    print("\n" + "═" * 60)
    print("  PROJECT 04 — TIME SERIES  |  ingest_influx.py")
    print("  Fullstack Data — Kenneth")
    print("═" * 60)

    if not os.path.exists(INPUT_PATH):
        print(f"\n  ✗  {INPUT_PATH} not found. Run generate_sensor.py first.\n")
        raise SystemExit(1)

    token = get_token()

    # ── Connect ───────────────────────────────────────────────────────────────
    section("STEP 1 — CONNECT")
    print(f"  Connecting to InfluxDB at {INFLUX_URL} …")
    client = InfluxDBClient(url=INFLUX_URL, token=token, org=INFLUX_ORG)
    health = client.health()
    print(f"  ✓  InfluxDB health: {health.status}  (version: {health.version})")

    write_api = client.write_api(write_options=SYNCHRONOUS)
    print(f"  ✓  Write API ready  (bucket: {INFLUX_BUCKET})")

    # ── Load data ─────────────────────────────────────────────────────────────
    section("STEP 2 — LOAD PARQUET")
    print(f"  Loading {INPUT_PATH} …")
    df = pd.read_parquet(INPUT_PATH)
    total_rows    = len(df)
    total_batches = (total_rows + BATCH_SIZE - 1) // BATCH_SIZE
    print(f"  ✓  Rows:    {total_rows:,}")
    print(f"  ✓  Batches: {total_batches}")

    # ── Ingest ────────────────────────────────────────────────────────────────
    section("STEP 3 — INGEST  (line protocol)")
    print(f"  Batch size: {BATCH_SIZE:,} points\n")

    t_ingest_start = time.time()
    rows_written   = 0

    for batch_num in range(total_batches):
        start_idx = batch_num * BATCH_SIZE
        end_idx   = min(start_idx + BATCH_SIZE, total_rows)
        batch     = df.iloc[start_idx:end_idx]

        lines = df_to_line_protocol(batch)
        write_api.write(bucket=INFLUX_BUCKET, record=lines)

        rows_written += len(batch)
        elapsed = time.time() - t_ingest_start
        rate    = rows_written / elapsed if elapsed > 0 else 0
        pct     = rows_written / total_rows * 100
        print(f"  Batch {batch_num+1:>5}/{total_batches}  |  "
              f"{rows_written:>12,} rows  ({pct:5.1f}%)  |  "
              f"{rate:>10,.0f} rows/s")

    t_ingest_end    = time.time()
    ingest_duration = t_ingest_end - t_ingest_start

    print(f"\n  ✓  Ingest complete in {ingest_duration:.1f}s")
    print(f"  ✓  Throughput: {total_rows / ingest_duration:,.0f} rows/s")

    # ── Verify via Flux query ─────────────────────────────────────────────────
    section("STEP 4 — VERIFY ROW COUNT")
    print(f"  Querying InfluxDB for row count via Flux …\n")

    query_api = client.query_api()
    flux_count = f"""
        from(bucket: "{INFLUX_BUCKET}")
          |> range(start: -8d)
          |> filter(fn: (r) => r._measurement == "{MEASUREMENT}")
          |> filter(fn: (r) => r._field == "temperature")
          |> count()
          |> sum()
    """

    try:
        result  = query_api.query(flux_count)
        db_count = sum(
            record.get_value()
            for table in result
            for record in table.records
        )
        print(f"  Rows in InfluxDB: {db_count:,}  (expected: {total_rows:,})")
        match = "✓ match" if db_count == total_rows else "✗ MISMATCH — InfluxDB may still be compacting"
        print(f"  Status: {match}")
    except Exception as e:
        print(f"  ⚠  Count query failed: {e}")
        print(f"     InfluxDB may still be writing to disk. Proceed to benchmark.")

    # ── Data model reminder ───────────────────────────────────────────────────
    section("DATA MODEL REFERENCE")
    model = [
        {"key": "measurement", "type": "—",    "value": MEASUREMENT,   "indexed": "—"},
        {"key": "device_id",   "type": "TAG",   "value": "sensor_001…sensor_030", "indexed": "✓"},
        {"key": "temperature", "type": "FIELD", "value": "float",       "indexed": "✗"},
        {"key": "humidity",    "type": "FIELD", "value": "float",       "indexed": "✗"},
        {"key": "pressure",    "type": "FIELD", "value": "float",       "indexed": "✗"},
        {"key": "battery_pct", "type": "FIELD", "value": "float",       "indexed": "✗"},
        {"key": "is_anomaly",  "type": "FIELD", "value": "bool",        "indexed": "✗"},
        {"key": "ts",          "type": "TIME",  "value": "nanoseconds", "indexed": "✓"},
    ]
    print(tabulate(model, headers="keys", tablefmt="rounded_outline"))
    print(f"""
  REMEMBER:
    device_id is a TAG → filter by it freely, it is indexed.
    temperature is a FIELD → filtering on field values scans all points.
    All Flux queries must start with range() — InfluxDB always filters by time first.
    """)

    # ── Summary ───────────────────────────────────────────────────────────────
    section("INGEST SUMMARY")
    summary = [
        {"metric": "Rows loaded",       "value": f"{rows_written:,}"},
        {"metric": "Ingest duration",   "value": f"{ingest_duration:.1f}s"},
        {"metric": "Throughput",        "value": f"{total_rows / ingest_duration:,.0f} rows/s"},
        {"metric": "Bucket",            "value": INFLUX_BUCKET},
        {"metric": "Measurement",       "value": MEASUREMENT},
        {"metric": "Tags",              "value": "device_id"},
        {"metric": "Fields",            "value": "temperature, humidity, pressure, battery_pct, is_anomaly"},
    ]
    print(tabulate(summary, headers="keys", tablefmt="rounded_outline"))
    print(f"\n  Next step: python benchmark_queries.py\n")

    write_api.close()
    client.close()


if __name__ == "__main__":
    main()