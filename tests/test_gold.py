import csv
import json
from decimal import Decimal

import pytest
from pyspark.sql.types import DateType, DecimalType, IntegerType, TimestampType

from src.cdc_quality_recovery import bronze, quality, silver
from src.cdc_quality_recovery.spark_session import create_spark
from src.gold import publish as gold_publish

TEST_POLICY = {
    "patients": {"source_system": ["HMS", "CLINIC_PORTAL", "PARTNER"]},
    "clinics": {"active_flag": ["0", "1"]},
    "appointments": {
        "appointment_status": ["SCHEDULED", "COMPLETED", "CANCELLED", "NO_SHOW"],
        "booking_channel": ["APP", "ONLINE", "PHONE", "WALK_IN"],
    },
    "visits": {
        "visit_type": ["CONSULTATION", "DIAGNOSTIC", "FOLLOW_UP"],
        "visit_status": ["COMPLETED"],
    },
    "billing": {"bill_status": ["ISSUED"]},
    "payments": {"payment_status": ["SUCCESS", "PENDING", "FAILED"]},
}


@pytest.fixture(scope="module")
def spark():
    session = create_spark()
    yield session
    session.stop()


def _make_silver(spark, root, batch_id="GOLD-B1", bad_patient=False):
    rows = {
        "patients": [
            ["P1", "Synthetic Patient 1", "1990-01-01", "Bengaluru", "2025-01-01", "HMS", "2026-01-01 10:00:00"],
        ],
        "clinics": [
            ["C1", "CareBridge Central", "Bengaluru", "South", "1"],
        ],
        "appointments": [
            ["A1", "P1", "C1", "2026-01-02 10:00:00", "COMPLETED", "APP", "2026-01-02 11:00:00"],
        ],
        "visits": [
            ["V1", "A1", "P1", "C1", "2026-01-02 10:30:00", "CONSULTATION", "COMPLETED"],
        ],
        "billing": [
            ["B1", "V1", "2026-01-02", "1000.00", "100.00", "900.00", "ISSUED", "2026-01-02 12:00:00"],
        ],
        "payments": [
            ["PY1", "B1", "2026-01-02 13:00:00", "600.00", "SUCCESS", "REF1"],
            ["PY2", "B1", "2026-01-02 14:00:00", "300.00", "PENDING", "REF2"],
        ],
    }
    if bad_patient:
        rows["patients"].append(
            ["P_BAD", "Invalid DOB", "2026-06-01", "Pune", "2025-01-01", "HMS", "2026-01-03 10:00:00"]
        )

    ing_reports = []
    for ds, fields in quality.SCHEMAS.items():
        rel = f"data/bronze/batch={batch_id}/{ds}.csv"
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(fields + list(bronze.METADATA_COLUMNS))
            for r in rows[ds]:
                writer.writerow(r + [batch_id, "2026-12-29T10:00:00+00:00", f"{ds}.csv"])
        ing_reports.append({
            "dataset": ds,
            "batch_id": batch_id,
            "status": "SUCCESS",
            "bronze_path": rel,
        })

    bronze_manifest = bronze.process_batch(
        {"batch_id": batch_id, "status": "SUCCESS", "datasets": ing_reports},
        spark,
        root=root,
        delta_root=root / "data/bronze/delta",
        processing_manifest_root=root / "reports/bronze",
    )
    return silver.process_batch(
        bronze_manifest,
        spark,
        root=root,
        silver_delta_root=root / "data/silver/delta",
        silver_manifest_root=root / "reports/silver",
        quality_report_root=root / "reports/quality",
        quarantine_root=root / "data/quarantine",
        checkpoint_dir=root / "reports/pipeline_runs/silver_cdc_checkpoints",
        policy=TEST_POLICY,
    )


def test_gold_publish_types_privacy_reconciliation_and_idempotency(spark, tmp_path):
    root = tmp_path / "repo"
    silver_manifest = _make_silver(spark, root)

    result = gold_publish.publish_gold_batch(silver_manifest, spark, root=root)
    assert result["status"] == "SUCCESS"
    assert result["publish_allowed"] is True
    assert len(result["tables"]) == len(gold_publish.CORE_TABLES) + len(gold_publish.ANALYTICS_TABLES)

    # Privacy invariant on Gold patients.
    patients_df = spark.read.format("delta").load(str(root / "data/gold/delta/patients"))
    assert "full_name" not in patients_df.columns
    assert "date_of_birth" not in patients_df.columns
    assert isinstance(patients_df.schema["registration_date"].dataType, DateType)
    assert isinstance(patients_df.schema["updated_at"].dataType, TimestampType)

    # Proper typed numeric/date/timestamp columns.
    billing_df = spark.read.format("delta").load(str(root / "data/gold/delta/billing"))
    assert isinstance(billing_df.schema["bill_date"].dataType, DateType)
    assert isinstance(billing_df.schema["net_amount"].dataType, DecimalType)
    clinics_df = spark.read.format("delta").load(str(root / "data/gold/delta/clinics"))
    assert isinstance(clinics_df.schema["active_flag"].dataType, IntegerType)

    # Payment collection analytics: 900 billed, 600 SUCCESS paid -> 300 outstanding.
    coll = spark.read.format("delta").load(str(root / "data/gold/delta/payment_collection_summary")).first()
    assert Decimal(str(coll["net_amount"])) == Decimal("900.00")
    assert Decimal(str(coll["amount_paid"])) == Decimal("600.00")
    assert Decimal(str(coll["outstanding_amount"])) == Decimal("300.00")

    # Reconciliation manifest passes.
    recon = json.loads((root / result["gold_reconciliation_path"]).read_text())
    assert recon["status"] == "PASSED"
    assert recon["privacy_check"]["status"] == "PASSED"

    # Idempotent rerun preserves exact row counts.
    rerun = gold_publish.publish_gold_batch(silver_manifest, spark, root=root)
    assert rerun["status"] == "SUCCESS"
    assert spark.read.format("delta").load(str(root / "data/gold/delta/payments")).count() == 2


def test_gold_blocked_when_quality_fails_writes_no_gold_tables(spark, tmp_path):
    root = tmp_path / "repo"
    silver_manifest = _make_silver(spark, root, batch_id="GOLD-BAD", bad_patient=True)
    assert silver_manifest["quality_gate"] == "BLOCK"
    assert silver_manifest["gold_allowed"] is False

    result = gold_publish.publish_gold_batch(silver_manifest, spark, root=root)
    assert result["status"] == "BLOCKED"
    assert result["publish_allowed"] is False
    assert "CRITICAL_DATA_QUALITY_FAILURE" in result["blocking_reasons"]
    assert not (root / "data/gold/delta").exists()


def test_gold_blocked_when_silver_reconciliation_fails(spark, tmp_path):
    root = tmp_path / "repo"
    silver_manifest = _make_silver(spark, root, batch_id="GOLD-RECON-FAIL")
    silver_manifest["datasets"][0]["silver_row_count"] = 999

    result = gold_publish.publish_gold_batch(silver_manifest, spark, root=root)
    assert result["status"] == "BLOCKED"
    assert result["publish_allowed"] is False
    assert "FINAL_RECONCILIATION_FAILED" in result["blocking_reasons"]
    assert not (root / "data/gold/delta").exists()
