"""Shared helpers for Open-Meteo ingestion DAGs (weather, air quality).

Flow: Open-Meteo API -> RustFS (s3://raw/open_meteo/<dataset>/...) -> Postgres raw.<table> (jsonb)
dbt picks up from raw.* as a `source`; all parsing of the payload happens in dbt staging.
"""

import csv
import json
import re
import logging
from datetime import UTC, datetime
from pathlib import Path

import requests
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook

S3_CONN_ID = "rustfs_conn"
POSTGRES_CONN_ID = "postgres_conn"
BUCKET = "raw"

# Single source of truth for locations: the same CSV is loaded by `dbt seed`
PROVINCES_CSV = Path("/opt/airflow/dbt/demo_project/seeds/th_provinces.csv")

RAW_TABLE_DDL = """
create schema if not exists raw;
create table if not exists raw.{table} (
    object_key  text        not null,
    location_id text        not null,
    payload     jsonb       not null,
    fetched_at  timestamptz not null,
    loaded_at   timestamptz not null default now(),
    primary key (object_key, location_id)
);
-- dbt incremental models filter on loaded_at; without this index each run scans all of raw
create index if not exists {table}_loaded_at_idx on raw.{table} (loaded_at);
"""

def load_locations() -> list[dict]:
    with PROVINCES_CSV.open(encoding="utf-8") as f:
        return list(csv.DictReader(f))


def fetch_to_s3(url: str, params: dict, dataset: str, run_id: str) -> str:
    """Call Open-Meteo for every location in one request and store the raw response in RustFS."""
    locations = load_locations()
    fetched_at = datetime.now(UTC)
    logging.info("Fetching Open-Meteo data for %d locations", len(locations))

    resp = requests.get(
        url,
        params={
            **params,
            "latitude": ",".join(loc["latitude"] for loc in locations),
            "longitude": ",".join(loc["longitude"] for loc in locations),
        },
        timeout=60,
    )
    resp.raise_for_status()
    logging.info("Fetched Open-Meteo data in %.1f seconds", resp.elapsed.total_seconds())
    body = resp.json()
    logging.info("Open-Meteo response: %s", json.dumps(body, ensure_ascii=False)[:200] + "...")
    # Open-Meteo returns an object for one location, a list (same order as input) for many
    responses = body if isinstance(body, list) else [body]

    doc = {
        "fetched_at": fetched_at.isoformat(),
        "source_url": url,
        "params": params,
        "results": [
            {"location_id": loc["location_id"], "response": r}
            for loc, r in zip(locations, responses, strict=True)
        ],
    }

    safe_run_id = re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)
    key = f"open_meteo/{dataset}/dt={fetched_at:%Y-%m-%d}/{fetched_at:%H%M%S}_{safe_run_id}.json"

    s3 = S3Hook(aws_conn_id=S3_CONN_ID)
    if not s3.check_for_bucket(BUCKET):
        s3.create_bucket(bucket_name=BUCKET)
    s3.load_string(json.dumps(doc, ensure_ascii=False), key=key, bucket_name=BUCKET, replace=True)
    return key


def load_s3_to_raw(object_key: str, table: str) -> int:
    """Append this batch to raw.<table> (append-only: raw keeps every batch).

    Retrying the same object is a no-op thanks to ON CONFLICT on the primary key.
    All rows of one batch share the same loaded_at (now() = transaction start),
    which is what dbt incremental models use as their high-water mark.
    """
    logging.info("Loading %s to raw.%s", object_key, table)
    doc = json.loads(S3Hook(aws_conn_id=S3_CONN_ID).read_key(object_key, BUCKET))
    rows = [
        (object_key, r["location_id"], json.dumps(r["response"], ensure_ascii=False), doc["fetched_at"])
        for r in doc["results"]
    ]

    pg = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = pg.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(RAW_TABLE_DDL.format(table=table))
            logging.info("Inserting %d rows", len(rows))
            cur.executemany(
                f"insert into raw.{table} (object_key, location_id, payload, fetched_at)"
                " values (%s, %s, %s::jsonb, %s)"
                " on conflict (object_key, location_id) do nothing",
                rows,
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    logging.info("Inserted Completed")
    return len(rows)
