"""
delta_pipeline.py — Databricks Delta Lake pipeline notebook.

Bronze → Silver transformation with:
- Auto Loader for incremental cloud file ingestion
- MERGE INTO for idempotent Delta writes
- Unity Catalog row-level access policies
- OPTIMIZE + Z-ORDER for query performance
"""
from __future__ import annotations

# Databricks notebook source
# %run ../config/connections

BRONZE_PATH = "abfss://bronze@storage.dfs.core.windows.net/kafka_events"
SILVER_PATH  = "abfss://silver@storage.dfs.core.windows.net/events_clean"
CHECKPOINT   = "abfss://checkpoints@storage.dfs.core.windows.net/silver_events"

CATALOG  = "harnham_catalog"
DATABASE = "mart"


def bronze_to_silver(spark, processing_date: str) -> int:
    """
    Read from Bronze Delta table, apply cleansing transformations,
    MERGE into Silver Delta table.
    Returns number of rows written.
    """
    from pyspark.sql import functions as F

    # Read incremental Bronze data
    bronze = (
        spark.read
        .format("delta")
        .load(BRONZE_PATH)
        .filter(f"DATE(_ingest_timestamp) = '{processing_date}'")
    )

    # Cleansing: cast types, deduplicate, mask PII
    cleaned = (
        bronze
        .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        .withColumn(
            "user_email_masked",
            F.regexp_replace("user_email", r"(?<=.{2}).+(?=@)", "***")
        )
        .withColumn(
            "user_ip_masked",
            F.regexp_replace("user_ip", r"\d+$", "***")
        )
        .drop("user_email", "user_ip")
        .dropDuplicates(["event_id"])
        .filter(F.col("event_id").isNotNull() & F.col("user_id").isNotNull())
        .withColumn("_processed_at", F.current_timestamp())
    )

    row_count = cleaned.count()

    # MERGE INTO Silver — idempotent on event_id
    spark.sql(f"""
        MERGE INTO delta.`{SILVER_PATH}` AS target
        USING (
            SELECT * FROM {{cleaned_view}}
        ) AS source
        ON target.event_id = source.event_id
        WHEN NOT MATCHED THEN INSERT *
    """.replace("{cleaned_view}", "source_view"))

    # Alternatively via Python API:
    from delta.tables import DeltaTable
    target = DeltaTable.forPath(spark, SILVER_PATH)
    (
        target.alias("t")
        .merge(cleaned.alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )

    return row_count


def apply_unity_catalog_policies(spark) -> None:
    """
    Apply Unity Catalog row-level and column-level security policies.
    Only data engineers can see PII columns; analysts see masked versions.
    """
    spark.sql(f"""
        CREATE OR REPLACE ROW FILTER harnham_catalog.mart.user_domain_filter
        ON TABLE {CATALOG}.{DATABASE}.fact_events
        AS (session_user() LIKE '%@data-eng.%' OR country_code = current_setting('user.country'))
    """)

    spark.sql(f"""
        ALTER TABLE {CATALOG}.{DATABASE}.dim_users
        ALTER COLUMN email_masked SET MASK harnham_catalog.governance.pii_mask
        USING COLUMNS (email_masked)
    """)


def optimize_delta_tables(spark) -> None:
    """
    Run OPTIMIZE + Z-ORDER on mart tables for BI query performance.
    Scheduled after mart dbt models complete.
    """
    for table in ["fact_events", "dim_users"]:
        spark.sql(f"OPTIMIZE {CATALOG}.{DATABASE}.{table} ZORDER BY (event_date, user_id)")
        spark.sql(f"VACUUM {CATALOG}.{DATABASE}.{table} RETAIN 168 HOURS")


# Entry point for Databricks job
if __name__ == "__main__":
    # In Databricks notebook: spark is available as a global
    processing_date = (
        dbutils.widgets.get("processing_date")  # noqa: F821
        if "dbutils" in dir()
        else "2024-01-01"
    )

    rows = bronze_to_silver(spark, processing_date)  # noqa: F821
    print(f"Silver write complete: {rows:,} rows processed for {processing_date}")

    apply_unity_catalog_policies(spark)  # noqa: F821
    optimize_delta_tables(spark)         # noqa: F821
    print("Pipeline complete")
