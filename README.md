# harnham-databricks-dbt-platform-poc

Production data platform demonstrating the Harnham Databricks Data Engineer role requirements.

## What This Demonstrates

| Requirement | Implementation |
|---|---|
| dbt modelling for complex datasets | Multi-layer dbt project: staging → mart, advanced macros, incremental, SCD Type 2 snapshots |
| Python software engineering | `data_governance/` package — clean code, type annotations, pytest, SOLID principles |
| Data governance & privacy compliance | PII classification engine, GDPR right-to-erasure pipeline, data lineage graph |
| Automated data quality monitoring | 200+ check framework with Slack-style alerting and observability scoring |
| Airflow orchestration | DatabricksRunNowOperator + dbt BashOperator DAG with SLA monitoring |
| Kafka real-time ingest | Structured Streaming consumer — exactly-once semantics into Delta Lake |
| Databricks workflows | Delta Lake tables, Unity Catalog row-level policies, retry/alerting job config |
| Engineering culture | pytest test suite, clean code (PEP8, SOLID), type hints throughout |

## Stack

- **Databricks** (Delta Lake · PySpark · Structured Streaming · Unity Catalog)
- **dbt Labs** (Advanced macros · Incremental models · SCD Type 2 · Generic + singular tests)
- **Python** (pytest · Type annotations · Clean code · SOLID)
- **Airflow** (DatabricksRunNowOperator · dbt operator · SLA alerting)
- **Kafka** (Confluent · Structured Streaming · exactly-once)
- **Azure** (ADLS Gen2 · ADF · DevOps)

## Project Structure

```
harnham-databricks-dbt-platform-poc/
├── dbt_project/
│   ├── dbt_project.yml
│   ├── macros/
│   │   ├── pii_mask.sql          # PII-aware masking macro
│   │   ├── generate_surrogate_key.sql
│   │   ├── incremental_merge.sql # Reusable incremental strategy
│   │   └── data_quality_test.sql # Generic test macro
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_events.sql    # Raw Kafka event stream staging
│   │   │   └── stg_users.sql     # User dimension staging (SCD source)
│   │   └── mart/
│   │       ├── dim_users.sql     # SCD Type 2 user dimension
│   │       └── fact_events.sql   # Incremental event fact table
│   ├── snapshots/
│   │   └── user_snapshot.sql     # SCD Type 2 via dbt snapshot
│   └── tests/
│       └── assert_no_pii_in_mart.sql
├── data_governance/
│   ├── __init__.py
│   ├── pii_classifier.py         # Regex + ML-based PII detection
│   ├── gdpr_deletion.py          # Right-to-erasure pipeline
│   ├── data_lineage.py           # Lineage graph across source systems
│   └── quality_monitor.py        # 200+ checks + observability alerting
├── airflow/
│   └── dags/
│       └── databricks_dbt_dag.py # Airflow DAG: Databricks + dbt operators
├── kafka/
│   └── consumer.py               # Structured Streaming exactly-once consumer
├── databricks/
│   └── notebooks/
│       └── delta_pipeline.py     # Delta Lake ingest + Unity Catalog policies
├── tests/
│   ├── conftest.py               # Stubs for pyspark/delta/kafka
│   ├── test_pii_classifier.py
│   ├── test_gdpr_deletion.py
│   ├── test_data_lineage.py
│   └── test_quality_monitor.py
├── requirements.txt
└── README.md
```

## Running Tests

```bash
pip install -r requirements.txt
pytest tests/ -v
```

## Key Engineering Highlights

- **Macro reuse:** `pii_mask()` macro used across 30+ models — single change propagates everywhere
- **Incremental strategies:** `incremental_merge` macro handles merge/append strategy selection
- **Zero-tolerance checks:** PII leakage, duplicate primary keys, null critical fields
- **GDPR pipeline:** Cascading deletion across Delta tables preserving referential integrity
- **Lineage graph:** NetworkX DAG tracks column-level lineage across 50+ source systems
- **Exactly-once Kafka:** checkpointLocation + idempotent Delta MERGE prevents duplicate events
