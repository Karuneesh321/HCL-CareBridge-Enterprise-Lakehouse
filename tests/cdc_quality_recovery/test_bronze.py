import csv
import json
from pathlib import Path

import pytest
from src.cdc_quality_recovery import bronze, quality
from src.cdc_quality_recovery.spark_session import create_spark


@pytest.fixture(scope="module")
def spark():
    session = create_spark()
    yield session
    session.stop()


def _row(dataset, batch_id, marker):
    values = {
        "patients": [marker, "Synthetic Patient", "1990-01-01", "Bengaluru", "2025-01-01", "HMS", "2026-01-01 10:00:00"],
        "clinics": [marker, "Test Clinic", "Bengaluru", "South", "1"],
        "appointments": [marker, "P1", "C1", "2026-01-02 10:00:00", "COMPLETED", "APP", "2026-01-02 11:00:00"],
        "visits": [marker, "A1", "P1", "C1", "2026-01-02 10:30:00", "CONSULTATION", "COMPLETED"],
        "billing": [marker, "V1", "2026-01-02", "1000", "100", "900", "ISSUED", "2026-01-02 12:00:00"],
        "payments": [marker, "B1", "2026-01-02 13:00:00", "900", "SUCCESS", "REF1"],
    }[dataset]
    return values + [batch_id, "2026-12-29T10:00:00+00:00", f"{dataset}.csv"]


def make_inputs(tmp_path, batch_id="BATCH-1", marker="KEY1"):
    root = tmp_path / "repo"
    reports = []
    for dataset, fields in quality.SCHEMAS.items():
        relative = f"data/bronze/source={dataset}/{dataset}.csv"
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(fields + list(bronze.METADATA_COLUMNS))
            writer.writerow(_row(dataset, batch_id, marker))
        reports.append({
            "dataset": dataset,
            "batch_id": batch_id,
            "status": "SUCCESS",
            "bronze_path": relative,
        })
    manifest = {
        "batch_id": batch_id,
        "status": "SUCCESS",
        "datasets": reports,
    }
    return root, manifest


def output_roots(tmp_path):
    root = tmp_path / "repo"
    return root, root / "data/bronze/delta", root / "reports/bronze"


def test_successful_write_and_metadata_preservation(spark, tmp_path):
    root, manifest = make_inputs(tmp_path)
    _, delta_root, report_root = output_roots(tmp_path)
    result = bronze.process_batch(manifest, spark, root, delta_root, report_root)

    assert result["status"] == "SUCCESS"
    assert result["batch_id"] == "BATCH-1"
    assert len(result["datasets"]) == 6
    for item in result["datasets"]:
        frame = spark.read.format("delta").load(item["delta_path"] if Path(item["delta_path"]).is_absolute() else str(root / item["delta_path"]))
        assert frame.count() == 1
        row = frame.first().asDict()
        assert row["batch_id"] == "BATCH-1"
        assert row["ingestion_time"] == "2026-12-29T10:00:00+00:00"
        assert row["source_file"] == f"{item['dataset']}.csv"
        assert item["row_count"] == 1
        assert "batch_id" in item["schema"]
    persisted = json.loads((report_root / "bronze_BATCH-1.json").read_text())
    assert persisted["status"] == "SUCCESS"


def test_same_batch_rerun_is_idempotent(spark, tmp_path):
    root, manifest = make_inputs(tmp_path)
    _, delta_root, report_root = output_roots(tmp_path)
    bronze.process_batch(manifest, spark, root, delta_root, report_root)
    bronze.process_batch(manifest, spark, root, delta_root, report_root)
    for dataset in quality.SCHEMAS:
        frame = spark.read.format("delta").load(str(delta_root / dataset))
        assert frame.count() == 1
        assert frame.select("batch_id").distinct().count() == 1


def test_separate_batches_keep_same_business_key_distinct(spark, tmp_path):
    root, first = make_inputs(tmp_path, "BATCH-1", "SAME-KEY")
    _, delta_root, report_root = output_roots(tmp_path)
    bronze.process_batch(first, spark, root, delta_root, report_root)
    second = dict(first, batch_id="BATCH-2")
    second["datasets"] = []
    for dataset, fields in quality.SCHEMAS.items():
        relative = f"data/bronze/batch=BATCH-2/{dataset}.csv"
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(fields + list(bronze.METADATA_COLUMNS))
            writer.writerow(_row(dataset, "BATCH-2", "SAME-KEY"))
        second["datasets"].append({
            "dataset": dataset,
            "batch_id": "BATCH-2",
            "status": "SUCCESS",
            "bronze_path": relative,
        })
    bronze.process_batch(second, spark, root, delta_root, report_root)
    for dataset in quality.SCHEMAS:
        frame = spark.read.format("delta").load(str(delta_root / dataset))
        assert frame.count() == 2
        assert {row.batch_id for row in frame.select("batch_id").collect()} == {"BATCH-1", "BATCH-2"}


def test_missing_input_fails_before_any_delta_write(spark, tmp_path):
    root, manifest = make_inputs(tmp_path)
    missing = root / manifest["datasets"][0]["bronze_path"]
    missing.unlink()
    _, delta_root, report_root = output_roots(tmp_path)
    with pytest.raises(ValueError, match="Missing or invalid Bronze CSV"):
        bronze.process_batch(manifest, spark, root, delta_root, report_root)
    assert not delta_root.exists()
    assert not report_root.exists()


def test_invalid_schema_fails_before_any_delta_write(spark, tmp_path):
    root, manifest = make_inputs(tmp_path)
    invalid = root / manifest["datasets"][2]["bronze_path"]
    invalid.write_text("wrong,header\na,b\n", encoding="utf-8")
    _, delta_root, report_root = output_roots(tmp_path)
    with pytest.raises(ValueError, match="Schema mismatch"):
        bronze.process_batch(manifest, spark, root, delta_root, report_root)
    assert not delta_root.exists()
    assert not report_root.exists()


def test_partial_failure_retry_recovers_without_duplicates(spark, tmp_path, monkeypatch):
    root, manifest = make_inputs(tmp_path)
    _, delta_root, report_root = output_roots(tmp_path)
    original_merge = bronze._merge_dataset
    completed = {"count": 0}

    def fail_after_one(session, dataset, source_path, target_path, batch_id):
        if completed["count"] == 1:
            raise RuntimeError("injected write failure")
        result = original_merge(session, dataset, source_path, target_path, batch_id)
        completed["count"] += 1
        return result

    monkeypatch.setattr(bronze, "_merge_dataset", fail_after_one)
    with pytest.raises(RuntimeError, match="injected write failure"):
        bronze.process_batch(manifest, spark, root, delta_root, report_root)
    failed = json.loads((report_root / "bronze_BATCH-1.json").read_text())
    assert failed["status"] == "FAILED"

    monkeypatch.setattr(bronze, "_merge_dataset", original_merge)
    recovered = bronze.process_batch(manifest, spark, root, delta_root, report_root)
    assert recovered["status"] == "SUCCESS"
    for dataset in quality.SCHEMAS:
        assert spark.read.format("delta").load(str(delta_root / dataset)).count() == 1
    assert json.loads((report_root / "bronze_BATCH-1.json").read_text())["status"] == "SUCCESS"
