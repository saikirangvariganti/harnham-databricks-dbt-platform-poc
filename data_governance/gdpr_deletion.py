"""
gdpr_deletion.py — GDPR Right-to-Erasure (Article 17) pipeline.

Executes cascading deletion across Delta Lake tables when a user submits
a deletion request. Preserves referential integrity by processing tables
in dependency order. Generates an audit trail for compliance reporting.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Callable, Dict, List, Optional


class DeletionStatus(Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


@dataclass
class TableDeletionSpec:
    """Specifies how to delete a user's data from a single table."""
    table_name: str
    user_id_column: str
    deletion_type: str = "hard_delete"   # "hard_delete" | "soft_delete" | "anonymise"
    depends_on: List[str] = field(default_factory=list)
    anonymise_columns: List[str] = field(default_factory=list)


@dataclass
class DeletionRecord:
    user_id: str
    request_timestamp: datetime
    table_name: str
    rows_affected: int
    status: DeletionStatus
    error: Optional[str] = None


@dataclass
class DeletionRequest:
    user_id: str
    request_id: str
    submitted_at: datetime
    records: List[DeletionRecord] = field(default_factory=list)

    @property
    def is_complete(self) -> bool:
        return all(r.status == DeletionStatus.COMPLETED for r in self.records)

    @property
    def total_rows_deleted(self) -> int:
        return sum(r.rows_affected for r in self.records)


class GDPRDeletionPipeline:
    """
    Cascading GDPR deletion pipeline for Delta Lake tables.

    Processes deletion requests in topological order (respecting FK
    dependencies), applies hard delete or anonymisation per table spec,
    and generates a complete audit trail for compliance reporting.

    Production usage (Databricks):
        pipeline = GDPRDeletionPipeline(spark)
        pipeline.register_table(TableDeletionSpec("fact_events", "user_id"))
        pipeline.register_table(TableDeletionSpec("dim_users", "user_id",
                                    depends_on=["fact_events"]))
        audit = pipeline.execute("user-123", "req-456")
    """

    def __init__(self, executor: Optional[Callable] = None) -> None:
        """
        executor: callable(table_name, user_id_col, user_id, deletion_type)
                  → int (rows affected). Defaults to mock for testing.
        """
        self._specs: Dict[str, TableDeletionSpec] = {}
        self._executor = executor or self._default_executor
        self._audit_log: List[DeletionRequest] = []

    def register_table(self, spec: TableDeletionSpec) -> None:
        self._specs[spec.table_name] = spec

    def _topological_order(self) -> List[str]:
        """Sort tables so dependencies are processed before dependents."""
        visited: List[str] = []
        visiting: set = set()

        def visit(name: str) -> None:
            if name in visiting:
                raise ValueError(f"Circular dependency detected at: {name}")
            if name in visited:
                return
            visiting.add(name)
            spec = self._specs.get(name)
            if spec:
                for dep in spec.depends_on:
                    visit(dep)
            visiting.discard(name)
            visited.append(name)

        for table in self._specs:
            visit(table)
        return visited

    def _default_executor(
        self,
        table_name: str,
        user_id_col: str,
        user_id: str,
        deletion_type: str,
        anonymise_columns: List[str],
    ) -> int:
        """
        Default executor — simulates deletion for testing.
        In production this calls spark.sql() DELETE or UPDATE statements.
        """
        return 1  # simulated: 1 row affected

    def execute(self, user_id: str, request_id: str) -> DeletionRequest:
        """
        Execute deletion for a user across all registered tables.
        Returns a DeletionRequest with full audit trail.
        """
        request = DeletionRequest(
            user_id=user_id,
            request_id=request_id,
            submitted_at=datetime.utcnow(),
        )

        try:
            ordered = self._topological_order()
        except ValueError as e:
            record = DeletionRecord(
                user_id=user_id,
                request_timestamp=datetime.utcnow(),
                table_name="__pipeline__",
                rows_affected=0,
                status=DeletionStatus.FAILED,
                error=str(e),
            )
            request.records.append(record)
            return request

        for table_name in ordered:
            spec = self._specs.get(table_name)
            if not spec:
                continue

            record = DeletionRecord(
                user_id=user_id,
                request_timestamp=datetime.utcnow(),
                table_name=table_name,
                rows_affected=0,
                status=DeletionStatus.IN_PROGRESS,
            )

            try:
                rows = self._executor(
                    table_name,
                    spec.user_id_column,
                    user_id,
                    spec.deletion_type,
                    spec.anonymise_columns,
                )
                record.rows_affected = rows
                record.status = DeletionStatus.COMPLETED
            except Exception as exc:
                record.status = DeletionStatus.FAILED
                record.error = str(exc)

            request.records.append(record)

        self._audit_log.append(request)
        return request

    def audit_summary(self, request: DeletionRequest) -> Dict[str, object]:
        return {
            "request_id": request.request_id,
            "user_id": request.user_id,
            "submitted_at": request.submitted_at.isoformat(),
            "tables_processed": len(request.records),
            "total_rows_deleted": request.total_rows_deleted,
            "is_complete": request.is_complete,
            "failed_tables": [
                r.table_name
                for r in request.records
                if r.status == DeletionStatus.FAILED
            ],
        }
