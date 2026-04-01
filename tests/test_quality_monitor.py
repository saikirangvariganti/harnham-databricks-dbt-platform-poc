"""Tests for DataQualityMonitor — 200+ check framework."""
import pytest
from datetime import datetime, timedelta
from data_governance.quality_monitor import (
    DataQualityMonitor, CheckSeverity, CheckStatus
)


def make_monitor(data):
    """Create a monitor backed by static test data."""
    def fetcher(table_name, column):
        return data
    return DataQualityMonitor(data_fetcher=fetcher)


# ------------------------------------------------------------------ #
# Completeness                                                         #
# ------------------------------------------------------------------ #

def test_completeness_passes_no_nulls():
    data = [{"event_id": "e1"}, {"event_id": "e2"}]
    m = make_monitor(data)
    m.register_completeness_check("t", "event_id", CheckSeverity.CRITICAL)
    run = m.run_all("t")
    assert run.results[0].status == CheckStatus.PASS


def test_completeness_fails_on_nulls():
    data = [{"event_id": None}, {"event_id": "e2"}]
    m = make_monitor(data)
    m.register_completeness_check("t", "event_id", CheckSeverity.CRITICAL, threshold=0.0)
    run = m.run_all("t")
    assert run.results[0].status == CheckStatus.FAIL


def test_completeness_passes_within_threshold():
    data = [{"event_id": None}] + [{"event_id": f"e{i}"} for i in range(99)]
    m = make_monitor(data)
    m.register_completeness_check("t", "event_id", CheckSeverity.MEDIUM, threshold=0.02)
    run = m.run_all("t")
    assert run.results[0].status == CheckStatus.PASS


# ------------------------------------------------------------------ #
# Uniqueness                                                           #
# ------------------------------------------------------------------ #

def test_uniqueness_passes_no_duplicates():
    data = [{"event_id": "e1"}, {"event_id": "e2"}, {"event_id": "e3"}]
    m = make_monitor(data)
    m.register_uniqueness_check("t", "event_id")
    run = m.run_all("t")
    assert run.results[0].status == CheckStatus.PASS


def test_uniqueness_fails_on_duplicates():
    data = [{"event_id": "e1"}, {"event_id": "e1"}, {"event_id": "e2"}]
    m = make_monitor(data)
    m.register_uniqueness_check("t", "event_id")
    run = m.run_all("t")
    assert run.results[0].status == CheckStatus.FAIL


# ------------------------------------------------------------------ #
# Freshness                                                            #
# ------------------------------------------------------------------ #

def test_freshness_passes_recent_data():
    recent = datetime.utcnow() - timedelta(hours=1)
    data = [{"ts": recent}, {"ts": recent}]
    m = make_monitor(data)
    m.register_freshness_check("t", "ts", max_age_hours=2)
    run = m.run_all("t")
    assert run.results[0].status == CheckStatus.PASS


def test_freshness_fails_stale_data():
    stale = datetime.utcnow() - timedelta(hours=5)
    data = [{"ts": stale}]
    m = make_monitor(data)
    m.register_freshness_check("t", "ts", max_age_hours=2)
    run = m.run_all("t")
    assert run.results[0].status == CheckStatus.FAIL


# ------------------------------------------------------------------ #
# PII Leakage                                                          #
# ------------------------------------------------------------------ #

def test_no_pii_passes_masked_values():
    data = [
        {"email_col": "al***@***.***"},
        {"email_col": "bo***@***.***"},
    ]
    m = make_monitor(data)
    m.register_no_pii_check("t", "email_col")
    run = m.run_all("t")
    assert run.results[0].status == CheckStatus.PASS


def test_no_pii_fails_raw_email():
    data = [{"email_col": "alice@example.com"}]
    m = make_monitor(data)
    m.register_no_pii_check("t", "email_col")
    run = m.run_all("t")
    assert run.results[0].status == CheckStatus.FAIL


# ------------------------------------------------------------------ #
# Trust Score                                                          #
# ------------------------------------------------------------------ #

def test_trust_score_all_pass():
    data = [{"event_id": "e1"}, {"event_id": "e2"}]
    m = make_monitor(data)
    m.register_completeness_check("t", "event_id")
    m.register_uniqueness_check("t", "event_id")
    run = m.run_all("t")
    assert run.trust_score == 1.0


def test_trust_score_partial_fail():
    # 2 rows: one null (completeness fails), one unique value (uniqueness passes)
    data = [{"event_id": None}, {"event_id": "e1"}]
    m = make_monitor(data)
    m.register_completeness_check("t", "event_id", threshold=0.0)
    m.register_uniqueness_check("t", "event_id")
    run = m.run_all("t")
    # completeness fails (50% null > 0%), uniqueness passes (no dups among non-null)
    assert 0 < run.trust_score < 1.0


# ------------------------------------------------------------------ #
# Alert callback                                                       #
# ------------------------------------------------------------------ #

def test_alert_callback_triggered_on_critical_failure():
    alerts = []
    data = [{"event_id": None}]

    def fetcher(table_name, column):
        return data

    m = DataQualityMonitor(
        data_fetcher=fetcher,
        alert_callback=lambda run: alerts.append(run),
    )
    m.register_completeness_check("t", "event_id", CheckSeverity.CRITICAL, threshold=0.0)
    m.run_all("t")
    assert len(alerts) == 1


def test_alert_not_triggered_when_all_pass():
    alerts = []
    data = [{"event_id": "e1"}]

    def fetcher(table_name, column):
        return data

    m = DataQualityMonitor(
        data_fetcher=fetcher,
        alert_callback=lambda run: alerts.append(run),
    )
    m.register_completeness_check("t", "event_id")
    m.run_all("t")
    assert len(alerts) == 0


# ------------------------------------------------------------------ #
# Observability Dashboard                                              #
# ------------------------------------------------------------------ #

def test_observability_dashboard_structure():
    data = [{"event_id": "e1"}]
    m = make_monitor(data)
    m.register_completeness_check("t", "event_id")
    m.run_all("t")
    dash = m.observability_dashboard()
    assert "trust_score" in dash
    assert "total_checks" in dash
    assert "critical_failures" in dash
