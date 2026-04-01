"""
pii_classifier.py — Automated PII detection for data governance compliance.

Combines regex-based pattern matching with a lightweight heuristic classifier
to identify PII columns across Delta tables. Used to enforce data masking
policies and generate compliance reports.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional


class PIIType(Enum):
    EMAIL = "EMAIL"
    PHONE = "PHONE"
    NAME = "NAME"
    IP_ADDRESS = "IP_ADDRESS"
    NATIONAL_ID = "NATIONAL_ID"
    DATE_OF_BIRTH = "DATE_OF_BIRTH"
    ADDRESS = "ADDRESS"
    CREDIT_CARD = "CREDIT_CARD"
    UNKNOWN = "UNKNOWN"


@dataclass
class PIIDetection:
    column_name: str
    pii_type: PIIType
    confidence: float          # 0.0 – 1.0
    detection_method: str      # "regex" | "heuristic" | "combined"
    sample_match: Optional[str] = None


@dataclass
class ColumnClassification:
    column_name: str
    detections: List[PIIDetection] = field(default_factory=list)

    @property
    def is_pii(self) -> bool:
        return any(d.confidence >= 0.7 for d in self.detections)

    @property
    def highest_confidence(self) -> float:
        return max((d.confidence for d in self.detections), default=0.0)

    @property
    def primary_pii_type(self) -> Optional[PIIType]:
        if not self.is_pii:
            return None
        return max(self.detections, key=lambda d: d.confidence).pii_type


# Regex patterns — ordered by specificity
_REGEX_PATTERNS: Dict[PIIType, re.Pattern] = {
    PIIType.EMAIL: re.compile(
        r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$"
    ),
    PIIType.PHONE: re.compile(
        r"^\+?[\d\s\-\(\)]{7,15}$"
    ),
    PIIType.IP_ADDRESS: re.compile(
        r"^\d{1,3}(?:\.\d{1,3}){3}$"
    ),
    PIIType.NATIONAL_ID: re.compile(
        r"^[A-Z]{2}\d{6}[A-Z]$|^\d{9}$"
    ),
    PIIType.CREDIT_CARD: re.compile(
        r"^\d{4}[\s\-]?\d{4}[\s\-]?\d{4}[\s\-]?\d{4}$"
    ),
    PIIType.DATE_OF_BIRTH: re.compile(
        r"^\d{4}-\d{2}-\d{2}$"
    ),
}

# Heuristic column name signals
_NAME_SIGNALS: Dict[PIIType, List[str]] = {
    PIIType.EMAIL: ["email", "e_mail", "mail"],
    PIIType.PHONE: ["phone", "mobile", "tel", "telephone", "contact_num"],
    PIIType.NAME: ["full_name", "first_name", "last_name", "surname", "forename"],
    PIIType.IP_ADDRESS: ["ip", "ip_address", "ipv4", "ipv6", "remote_addr"],
    PIIType.NATIONAL_ID: ["nino", "national_id", "nin", "ssn", "tax_id"],
    PIIType.DATE_OF_BIRTH: ["dob", "date_of_birth", "birth_date", "birthdate"],
    PIIType.ADDRESS: ["address", "street", "postcode", "zip_code", "city_line"],
    PIIType.CREDIT_CARD: ["card_number", "cc_number", "pan", "card_no"],
}


class PIIClassifier:
    """
    Classifies DataFrame columns as PII or non-PII using regex + heuristics.

    Designed to work with both pandas DataFrames (local testing) and
    PySpark DataFrames (production Databricks). The classify_schema() method
    accepts a list of (column_name, sample_values) tuples for flexibility.
    """

    def __init__(self, confidence_threshold: float = 0.7) -> None:
        self.confidence_threshold = confidence_threshold

    def classify_column(
        self,
        column_name: str,
        sample_values: Optional[List[str]] = None,
    ) -> ColumnClassification:
        classification = ColumnClassification(column_name=column_name)
        col_lower = column_name.lower()

        # Heuristic: column name signals
        for pii_type, signals in _NAME_SIGNALS.items():
            if any(signal in col_lower for signal in signals):
                classification.detections.append(
                    PIIDetection(
                        column_name=column_name,
                        pii_type=pii_type,
                        confidence=0.75,
                        detection_method="heuristic",
                    )
                )

        # Regex: sample value matching
        if sample_values:
            for pii_type, pattern in _REGEX_PATTERNS.items():
                matches = [v for v in sample_values if v and pattern.match(str(v))]
                if matches:
                    match_ratio = len(matches) / len(sample_values)
                    if match_ratio >= 0.5:
                        confidence = min(0.5 + match_ratio * 0.5, 1.0)
                        classification.detections.append(
                            PIIDetection(
                                column_name=column_name,
                                pii_type=pii_type,
                                confidence=confidence,
                                detection_method="regex",
                                sample_match=matches[0],
                            )
                        )

        # Combined boost: name + regex agree
        if sample_values:
            for det in classification.detections:
                if det.detection_method == "heuristic":
                    for pii_type, pattern in _REGEX_PATTERNS.items():
                        if pii_type == det.pii_type:
                            matches = [
                                v for v in sample_values if v and pattern.match(str(v))
                            ]
                            if matches:
                                det.confidence = min(det.confidence + 0.15, 1.0)
                                det.detection_method = "combined"

        return classification

    def classify_schema(
        self, columns: List[tuple]
    ) -> Dict[str, ColumnClassification]:
        """
        Classify a list of (column_name, sample_values) tuples.
        Returns dict mapping column_name → ColumnClassification.
        """
        return {col: self.classify_column(col, samples) for col, samples in columns}

    def pii_columns(self, schema: Dict[str, ColumnClassification]) -> List[str]:
        return [col for col, cls in schema.items() if cls.is_pii]

    def compliance_report(
        self, schema: Dict[str, ColumnClassification]
    ) -> Dict[str, object]:
        pii = self.pii_columns(schema)
        return {
            "total_columns": len(schema),
            "pii_columns": len(pii),
            "pii_column_names": pii,
            "pii_types_found": list(
                {
                    cls.primary_pii_type.value
                    for cls in schema.values()
                    if cls.is_pii and cls.primary_pii_type
                }
            ),
            "compliance_risk": "HIGH" if pii else "LOW",
        }
