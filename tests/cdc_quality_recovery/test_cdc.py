import csv
import json
from decimal import Decimal
from pathlib import Path

import pytest

from src.cdc_quality_recovery.cdc import (
    initialize_snapshot,
    apply_event,
    current_view,
    historical_view,
    normalize_timestamp,
)
from src.cdc_quality_recovery.quality import SCHEMAS
from src.cdc_quality_recovery.spark_session import create_spark


@pytest.fixture(scope="module")
def spark():
    session = create_spark()
    yield session
    session.stop()


def test_timestamp_normalization():
    assert normalize_timestamp(
        "2026-02-01T15:30:00+05:30"
    ) == "2026-02-01 10:00:00.000000"


def test_cdc_end_to_end(spark, tmp_path):
    patients_csv = tmp_path / "patients.csv"
    billing_csv = tmp_path / "billing.csv"

    with patients_csv.open("w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(SCHEMAS["patients"])
        writer.writerow([
            "P1", "Synthetic Patient 1",
            "1990-01-01", "Bengaluru",
            "2025-01-01", "HMS",
            "2026-01-01 10:00:00"
        ])

    with billing_csv.open("w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(SCHEMAS["billing"])
        writer.writerow([
            "B1", "V1", "2026-01-01",
            "1000", "100", "900", "ISSUED",
            "2026-01-01 12:00:00"
        ])

    targets = {
        "patients": str(tmp_path / "patients_delta"),
        "billing": str(tmp_path / "billing_delta")
    }

    initialize_snapshot(
        spark, "patients",
        str(patients_csv), targets["patients"]
    )

    initialize_snapshot(
        spark, "billing",
        str(billing_csv), targets["billing"]
    )

    print("[PASS] Baseline Delta snapshots")

    policy = {
        "patients": {"source_system": ["HMS"]},
        "billing": {"bill_status": ["ISSUED"]}
    }

    accepted_keys = {"visits": {"V1"}}

    fixture_path = (
        Path(__file__).parent
        / "fixtures/cdc_changes.json"
    )

    events = json.loads(fixture_path.read_text())

    expected = [
        "APPLIED",
        "STALE",
        "DUPLICATE",
        "APPLIED",
        "APPLIED",
        "APPLIED",
        "DUPLICATE"
    ]

    for event, expected_status in zip(events, expected):
        result = apply_event(
            spark,
            event,
            targets[event["entity"]],
            policy,
            accepted_keys
        )

        print(
            event["entity"],
            event["operation"],
            result["status"],
            result["reason"]
        )

        assert result["status"] == expected_status

    print("[PASS] CDC INSERT, UPDATE and DELETE")
    print("[PASS] Duplicate event protection")
    print("[PASS] Out-of-order event protection")

    patient_history = spark.read.format("delta").load(
        targets["patients"]
    )

    assert patient_history.count() == 4

    assert patient_history.filter(
        "current_flag = true"
    ).groupBy("patient_id").count().filter(
        "count > 1"
    ).count() == 0

    print("[PASS] SCD Type 2 current-version uniqueness")

    current = current_view(spark, targets["patients"])

    assert current.count() == 1
    assert current.first()["city"] == "Pune"

    assert current.filter("patient_id = 'P2'").count() == 0

    assert patient_history.filter(
        "patient_id = 'P2' AND is_deleted = true"
    ).count() == 1

    print("[PASS] Soft-delete tombstone handling")

    historical = historical_view(
        spark,
        targets["patients"],
        "2026-01-20T10:00:00"
    )

    assert historical.first()["city"] == "Bengaluru"

    print("[PASS] Historical patient lookup")

    billing = current_view(spark, targets["billing"])

    assert billing.count() == 1

    revenue = Decimal(billing.first()["net_amount"])

    assert revenue == Decimal("1100")

    print("[PASS] Billing correction without double-counting")
    print("Revenue before: 900")
    print("Revenue after: 1100")
    print("Revenue adjustment: 200")

    before_replay = patient_history.count()

    for event in events:
        result = apply_event(
            spark,
            event,
            targets[event["entity"]],
            policy,
            accepted_keys
        )

        assert result["status"] in {"DUPLICATE", "STALE"}

    after_replay = spark.read.format("delta").load(
        targets["patients"]
    ).count()

    assert before_replay == after_replay

    print("[PASS] Full CDC batch replay is idempotent")

    print("\nPATIENT HISTORICAL VERSIONS")

    patient_history.select(
        "patient_id",
        "city",
        "source_sequence",
        "effective_from",
        "effective_to",
        "current_flag",
        "is_deleted"
    ).orderBy(
        "patient_id", "source_sequence"
    ).show(truncate=False)
