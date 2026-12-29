import csv
import json
from unittest.mock import MagicMock

import pytest

from src.cdc_quality_recovery import quality
from src.cdc_quality_recovery.spark_session import create_spark
from src.orchestration import pipeline

TEST_POLICY = {
    "patients": {"source_system": ["HMS"]},
    "clinics": {"active_flag": ["1"]},
    "appointments": {"appointment_status": ["COMPLETED"], "booking_channel": ["APP"]},
    "visits": {"visit_type": ["CONSULTATION"], "visit_status": ["COMPLETED"]},
    "billing": {"bill_status": ["ISSUED"]},
    "payments": {"payment_status": ["SUCCESS"]},
}


@pytest.fixture(scope="module")
def spark():
    session = create_spark()
    yield session
    session.stop()


def _write_ingestion_batch(root, batch_id="PIPE-1", bad_bill=False):
    rows = {
        "patients": [["P1", "Synth 1", "1990-01-01", "BLR", "2025-01-01", "HMS", "2026-01-01 10:00:00"]],
        "clinics": [["C1", "Clinic 1", "BLR", "South", "1"]],
        "appointments": [["A1", "P1", "C1", "2026-01-02 10:00:00", "COMPLETED", "APP", "2026-01-02 11:00:00"]],
        "visits": [["V1", "A1", "P1", "C1", "2026-01-02 10:30:00", "CONSULTATION", "COMPLETED"]],
        "billing": [["B1", "V1", "2026-01-02", "1000", "100", "999" if bad_bill else "900", "ISSUED", "2026-01-02 12:00:00"]],
        "payments": [["PY1", "B1", "2026-01-02 13:00:00", "900", "SUCCESS", "REF1"]],
    }
    reports = []
    for ds, fields in quality.SCHEMAS.items():
        rel = f"data/bronze/batch={batch_id}/{ds}.csv"
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("w", newline="", encoding="utf-8") as handle:
            w = csv.writer(handle)
            w.writerow(fields + ["batch_id", "ingestion_time", "source_file"])
            for r in rows[ds]:
                w.writerow(r + [batch_id, "2026-12-29T10:00:00+00:00", f"{ds}.csv"])
        reports.append({
            "dataset": ds,
            "batch_id": batch_id,
            "status": "SUCCESS",
            "bronze_path": rel,
        })
    ing_dir = root / "reports/ingestion"
    ing_dir.mkdir(parents=True, exist_ok=True)
    (ing_dir / f"batch_{batch_id}.json").write_text(
        json.dumps({
            "batch_id": batch_id,
            "status": "SUCCESS",
            "start_time": "2026-12-29T10:00:00+00:00",
            "datasets": reports,
        }),
        encoding="utf-8",
    )


def test_pipeline_end_to_end_and_idempotent_rerun(spark, tmp_path, monkeypatch):
    root = tmp_path / "repo"
    _write_ingestion_batch(root, batch_id="PIPE-OK")

    monkeypatch.setattr(
        pipeline.gold_publish.publication_gate,
        "reconcile_dataset",
        lambda report: ({"status": "PASSED"}, []),
    )
    monkeypatch.setattr(
        pipeline.gold_publish.publication_gate,
        "evaluate_dataset",
        lambda report: {"status": "PASSED"},
    )

    first = pipeline.run_pipeline(
        spark=spark,
        root=root,
        skip_mysql=True,
        ingestion_manifest_dir=root / "reports/ingestion",
        policy=TEST_POLICY,
    )
    assert first["status"] == "SUCCESS"
    assert first["stages"]["bronze"]["status"] == "SUCCESS"
    assert first["stages"]["silver"]["quality_gate"] == "PASS"
    assert first["stages"]["gold"]["publish_allowed"] is True
    assert first["stages"]["mysql"]["status"] == "SKIPPED_BY_FLAG"

    rerun = pipeline.run_pipeline(
        spark=spark,
        root=root,
        skip_mysql=True,
        ingestion_manifest_dir=root / "reports/ingestion",
        policy=TEST_POLICY,
    )
    assert rerun["status"] == "SUCCESS"
    assert (root / "reports/pipeline_runs/pipeline_PIPE-OK.json").is_file()


def test_pipeline_blocked_gate_stops_gold_and_mysql(spark, tmp_path, monkeypatch):
    root = tmp_path / "repo"
    _write_ingestion_batch(root, batch_id="PIPE-BLOCK", bad_bill=True)

    monkeypatch.setattr(
        pipeline.gold_publish.publication_gate,
        "reconcile_dataset",
        lambda report: ({"status": "PASSED"}, []),
    )
    monkeypatch.setattr(
        pipeline.gold_publish.publication_gate,
        "evaluate_dataset",
        lambda report: {"status": "PASSED"},
    )

    mysql_called = MagicMock()
    monkeypatch.setattr(pipeline.mysql_loader, "load_gold_to_mysql", mysql_called)

    result = pipeline.run_pipeline(
        spark=spark,
        root=root,
        skip_mysql=False,
        ingestion_manifest_dir=root / "reports/ingestion",
        policy=TEST_POLICY,
    )
    assert result["status"] == "BLOCKED"
    assert result["stages"]["gold"]["publish_allowed"] is False
    assert result["stages"]["mysql"]["status"] == "SKIPPED_GATE_BLOCKED"
    assert not (root / "data/gold/delta").exists()
    mysql_called.assert_not_called()
