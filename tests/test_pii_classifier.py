"""Tests for PIIClassifier — regex + heuristic PII detection."""
import pytest
from data_governance.pii_classifier import PIIClassifier, PIIType


@pytest.fixture
def classifier():
    return PIIClassifier(confidence_threshold=0.7)


def test_email_column_name_detected(classifier):
    cls = classifier.classify_column("user_email")
    assert cls.is_pii
    assert cls.primary_pii_type == PIIType.EMAIL


def test_phone_column_name_detected(classifier):
    cls = classifier.classify_column("phone_number")
    assert cls.is_pii
    assert cls.primary_pii_type == PIIType.PHONE


def test_name_column_detected(classifier):
    cls = classifier.classify_column("full_name")
    assert cls.is_pii
    assert cls.primary_pii_type == PIIType.NAME


def test_ip_column_detected(classifier):
    cls = classifier.classify_column("user_ip")
    assert cls.is_pii
    assert cls.primary_pii_type == PIIType.IP_ADDRESS


def test_non_pii_column_not_flagged(classifier):
    cls = classifier.classify_column("event_type")
    assert not cls.is_pii


def test_email_regex_on_sample_values(classifier):
    samples = ["alice@example.com", "bob@test.org", "charlie@corp.io"]
    cls = classifier.classify_column("contact", samples)
    assert cls.is_pii
    assert cls.primary_pii_type == PIIType.EMAIL


def test_mixed_sample_values_low_match_not_flagged(classifier):
    # Only 1/5 = 20% match — below 50% threshold
    samples = ["alice@example.com", "hello", "world", "data", "pipeline"]
    cls = classifier.classify_column("description", samples)
    email_detections = [d for d in cls.detections if d.pii_type == PIIType.EMAIL and d.detection_method == "regex"]
    assert not email_detections or all(d.confidence < 0.7 for d in email_detections)


def test_combined_boost_raises_confidence(classifier):
    samples = ["alice@example.com", "bob@domain.co.uk"]
    cls = classifier.classify_column("email", samples)
    assert cls.is_pii
    combined = [d for d in cls.detections if d.detection_method == "combined"]
    assert combined, "Expected combined detection when name + regex agree"
    assert combined[0].confidence > 0.75


def test_schema_classify_returns_all_columns(classifier):
    schema = [
        ("user_email", ["a@b.com"]),
        ("event_type", ["click", "view"]),
        ("phone_number", ["+447478123456"]),
    ]
    result = classifier.classify_schema(schema)
    assert len(result) == 3
    assert result["user_email"].is_pii
    assert result["phone_number"].is_pii


def test_pii_columns_returns_only_pii(classifier):
    schema = [
        ("email", ["x@y.com"]),
        ("score", ["0.9", "0.1"]),
    ]
    result = classifier.classify_schema(schema)
    pii = classifier.pii_columns(result)
    assert "email" in pii
    assert "score" not in pii


def test_compliance_report_high_risk(classifier):
    schema = [("user_email", ["a@b.com"]), ("event_id", [])]
    result = classifier.classify_schema(schema)
    report = classifier.compliance_report(result)
    assert report["compliance_risk"] == "HIGH"
    assert report["pii_columns"] >= 1


def test_compliance_report_low_risk(classifier):
    schema = [("event_id", []), ("event_type", [])]
    result = classifier.classify_schema(schema)
    report = classifier.compliance_report(result)
    assert report["compliance_risk"] == "LOW"
