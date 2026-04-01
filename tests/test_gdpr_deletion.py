"""Tests for GDPRDeletionPipeline — cascading deletion and audit trail."""
import pytest
from datetime import datetime
from data_governance.gdpr_deletion import (
    GDPRDeletionPipeline, TableDeletionSpec, DeletionStatus
)


@pytest.fixture
def pipeline():
    return GDPRDeletionPipeline()


@pytest.fixture
def pipeline_with_tables():
    p = GDPRDeletionPipeline()
    p.register_table(TableDeletionSpec("fact_events", "user_id"))
    p.register_table(TableDeletionSpec(
        "dim_users", "user_id",
        depends_on=["fact_events"]
    ))
    return p


def test_execute_returns_request_with_records(pipeline_with_tables):
    req = pipeline_with_tables.execute("user-123", "req-001")
    assert req.user_id == "user-123"
    assert req.request_id == "req-001"
    assert len(req.records) == 2


def test_all_records_completed(pipeline_with_tables):
    req = pipeline_with_tables.execute("user-123", "req-001")
    assert req.is_complete


def test_total_rows_deleted(pipeline_with_tables):
    req = pipeline_with_tables.execute("user-456", "req-002")
    assert req.total_rows_deleted == 2   # 1 row per table (default executor)


def test_dependency_order_respected():
    """fact_events must be processed before dim_users."""
    order = []

    def tracking_executor(table, col, uid, dtype, anon_cols):
        order.append(table)
        return 1

    p = GDPRDeletionPipeline(executor=tracking_executor)
    p.register_table(TableDeletionSpec("fact_events", "user_id"))
    p.register_table(TableDeletionSpec("dim_users", "user_id", depends_on=["fact_events"]))
    p.execute("u1", "r1")
    assert order.index("fact_events") < order.index("dim_users")


def test_failed_executor_records_error():
    def failing_executor(table, col, uid, dtype, anon_cols):
        raise RuntimeError("Databricks connection timeout")

    p = GDPRDeletionPipeline(executor=failing_executor)
    p.register_table(TableDeletionSpec("fact_events", "user_id"))
    req = p.execute("u1", "r1")
    assert any(r.status == DeletionStatus.FAILED for r in req.records)
    assert any("timeout" in (r.error or "") for r in req.records)


def test_circular_dependency_handled():
    p = GDPRDeletionPipeline()
    p.register_table(TableDeletionSpec("table_a", "user_id", depends_on=["table_b"]))
    p.register_table(TableDeletionSpec("table_b", "user_id", depends_on=["table_a"]))
    req = p.execute("u1", "r1")
    failed = [r for r in req.records if r.status == DeletionStatus.FAILED]
    assert failed, "Circular dependency should result in a failed record"


def test_audit_summary_structure(pipeline_with_tables):
    req = pipeline_with_tables.execute("user-789", "req-003")
    summary = pipeline_with_tables.audit_summary(req)
    assert summary["request_id"] == "req-003"
    assert summary["is_complete"] is True
    assert summary["tables_processed"] == 2
    assert isinstance(summary["submitted_at"], str)


def test_empty_pipeline_returns_empty_request():
    p = GDPRDeletionPipeline()
    req = p.execute("u1", "r1")
    assert len(req.records) == 0
    assert req.is_complete   # vacuously true — no failed records
