import csv
import json

import pytest

from src.cdc_quality_recovery.cdc import initialize_snapshot
from src.cdc_quality_recovery.quality import SCHEMAS
from src.cdc_quality_recovery.recovery import (
    run_cdc_batch,
    publication_decision,
    analytics_patient_view
)
from src.cdc_quality_recovery.spark_session import create_spark


@pytest.mark.parametrize(
    "quality,cdc,reconciliation,expected",
    [
        (True, True, True, True),
        (False, True, True, False),
        (True, False, True, False),
        (True, True, False, False)
    ]
)
def test_publication_gate(
    quality, cdc, reconciliation, expected
):
    result = publication_decision(
        {"gold_allowed": quality},
        {
            "status": "SUCCESS" if cdc else "FAILED",
            "gold_allowed": cdc
        },
        reconciliation
    )

    assert result["gold_allowed"] == expected


def test_partial_failure_recovery(tmp_path):
    spark = create_spark()

    try:
        source = tmp_path / "patients.csv"
        target = str(tmp_path / "patients_delta")
        checkpoints = tmp_path / "checkpoints"

        with source.open("w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(SCHEMAS["patients"])
            writer.writerow([
                "P1", "Synthetic Patient",
                "1990-01-01", "Bengaluru",
                "2025-01-01", "HMS",
                "2026-01-01 10:00:00"
            ])

        initialize_snapshot(
            spark, "patients", str(source), target
        )

        events = [
            {
                "entity": "patients",
                "business_key": "P1",
                "operation": "UPDATE",
                "source_sequence": 1,
                "event_timestamp": "2026-02-01T10:00:00",
                "payload": {"city": "Pune"}
            },
            {
                "entity": "patients",
                "business_key": "P1",
                "operation": "UPDATE",
                "source_sequence": 2,
                "event_timestamp": "2026-03-01T10:00:00",
                "payload": {"city": "Mumbai"}
            }
        ]

        targets = {"patients": target}

        policy = {
            "patients": {"source_system": ["HMS"]}
        }

        failed = run_cdc_batch(
            spark, events, targets, policy, {},
            "RECOVERY_001", checkpoints,
            fail_after=1
        )

        assert failed["status"] == "FAILED"
        assert failed["applied"] == 1
        assert not failed["gold_allowed"]

        print("[PASS] Partial failure injected")
        print("[PASS] Gold publication blocked")

        recovered = run_cdc_batch(
            spark, events, targets, policy, {},
            "RECOVERY_001", checkpoints
        )

        assert recovered["status"] == "SUCCESS"
        assert recovered["attempt"] == 2
        assert recovered["duplicates"] == 1
        assert recovered["applied"] == 1

        history = spark.read.format("delta").load(target)

        assert history.count() == 3

        print("[PASS] Failed batch safely recovered")
        print("[PASS] No duplicate historical versions")

        repeated = run_cdc_batch(
            spark, events, targets, policy, {},
            "RECOVERY_001", checkpoints
        )

        assert repeated == recovered

        print("[PASS] Completed batch replay handled safely")

        with pytest.raises(ValueError):
            run_cdc_batch(
                spark, events[:1], targets, policy, {},
                "RECOVERY_001", checkpoints
            )

        print("[PASS] Batch content integrity verified")

        reporting = analytics_patient_view(spark, target)

        assert "full_name" not in reporting.columns
        assert "date_of_birth" not in reporting.columns
        assert reporting.first()["city"] == "Mumbai"

        print("[PASS] Sensitive fields excluded from analytics")

        saved = json.loads(
            (checkpoints / "RECOVERY_001.json").read_text()
        )

        assert saved["status"] == "SUCCESS"

        print("[PASS] Recovery manifest persisted")

        print("\nFINAL RECOVERY MANIFEST")
        print(json.dumps(saved, indent=2))

    finally:
        spark.stop()
