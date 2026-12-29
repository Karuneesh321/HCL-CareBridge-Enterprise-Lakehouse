import csv
import json
from pathlib import Path

import pytest

from src.cdc_quality_recovery import bronze, cdc, quality, recovery, silver
from src.cdc_quality_recovery.spark_session import create_spark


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


def _base_rows():
    return {
        "patients": [
            ["P1", "Synthetic Patient 1", "1990-01-01", "Bengaluru", "2025-01-01", "HMS", "2026-01-01 10:00:00"],
        ],
        "clinics": [
            ["C1", "Test Clinic", "Bengaluru", "South", "1"],
        ],
        "appointments": [
            ["A1", "P1", "C1", "2026-01-02 10:00:00", "COMPLETED", "APP", "2026-01-02 11:00:00"],
        ],
        "visits": [
            ["V1", "A1", "P1", "C1", "2026-01-02 10:30:00", "CONSULTATION", "COMPLETED"],
        ],
        "billing": [
            ["B1", "V1", "2026-01-02", "1000", "100", "900", "ISSUED", "2026-01-02 12:00:00"],
        ],
        "payments": [
            ["PY1", "B1", "2026-01-02 13:00:00", "900", "SUCCESS", "REF1"],
        ],
    }


def _make_bronze_batch(spark, root, batch_id="BATCH-1", rows_by_dataset=None):
    rows_by_dataset = rows_by_dataset or _base_rows()
    ingestion_reports = []
    for dataset, fields in quality.SCHEMAS.items():
        relative = f"data/bronze/batch={batch_id}/{dataset}.csv"
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(fields + list(bronze.METADATA_COLUMNS))
            for row in rows_by_dataset[dataset]:
                writer.writerow(row + [batch_id, "2026-12-29T10:00:00+00:00", f"{dataset}.csv"])
        ingestion_reports.append({
            "dataset": dataset,
            "batch_id": batch_id,
            "status": "SUCCESS",
            "bronze_path": relative,
        })

    ingestion_manifest = {
        "batch_id": batch_id,
        "status": "SUCCESS",
        "datasets": ingestion_reports,
    }
    return bronze.process_batch(
        ingestion_manifest,
        spark,
        root=root,
        delta_root=root / "data/bronze/delta",
        processing_manifest_root=root / "reports/bronze",
    )


def _silver_kwargs(root):
    return {
        "root": root,
        "silver_delta_root": root / "data/silver/delta",
        "silver_manifest_root": root / "reports/silver",
        "quality_report_root": root / "reports/quality",
        "quarantine_root": root / "data/quarantine",
        "checkpoint_dir": root / "reports/pipeline_runs/silver_cdc_checkpoints",
        "policy": TEST_POLICY,
    }


def test_bronze_to_silver_all_six_datasets_and_privacy(spark, tmp_path):
    root = tmp_path / "repo"
    bronze_manifest = _make_bronze_batch(spark, root)

    result = silver.process_batch(bronze_manifest, spark, **_silver_kwargs(root))

    assert result["status"] == "SUCCESS"
    assert result["quality_gate"] == "PASS"
    assert result["gold_allowed"] is True
    assert len(result["datasets"]) == 6

    for entry in result["datasets"]:
        assert entry["status"] == "SUCCESS"
        assert entry["accepted_count"] == 1
        assert entry["rejected_count"] == 0
        assert entry["silver_row_count"] == 1
        table_path = root / entry["delta_path"]
        frame = spark.read.format("delta").load(str(table_path))
        assert frame.count() == 1
        if entry["dataset"] in cdc.SUPPORTED_ENTITIES:
            assert entry["scd_type"] == "SCD2"
            assert "current_flag" in frame.columns
            assert "effective_from" in frame.columns
            assert "is_deleted" in frame.columns
        else:
            assert entry["scd_type"] == "TYPE1"
            for col in silver.LINEAGE_COLUMNS:
                assert col in frame.columns

    # Existing analytics privacy projection works on Silver patients Delta table.
    patient_view = recovery.analytics_patient_view(
        spark, str(root / "data/silver/delta/patients")
    )
    assert patient_view.count() == 1
    assert "full_name" not in patient_view.columns
    assert "date_of_birth" not in patient_view.columns

    persisted = json.loads((root / "reports/silver/silver_BATCH-1.json").read_text())
    assert persisted["status"] == "SUCCESS"
    assert persisted["gold_allowed"] is True
    assert (root / result["quality_summary_path"]).is_file()
    assert (root / result["quarantine_path"]).is_file()


def test_silver_same_batch_rerun_is_idempotent(spark, tmp_path):
    root = tmp_path / "repo"
    bronze_manifest = _make_bronze_batch(spark, root)

    first = silver.process_batch(bronze_manifest, spark, **_silver_kwargs(root))
    second = silver.process_batch(bronze_manifest, spark, **_silver_kwargs(root))

    assert first["status"] == "SUCCESS"
    assert second["status"] == "SUCCESS"
    for entry in second["datasets"]:
        assert entry["silver_row_count"] == 1
        assert entry["history_row_count"] == 1
        if entry["dataset"] in cdc.SUPPORTED_ENTITIES:
            assert entry["cdc_status"] == "NO_CHANGES"


def test_silver_incremental_batch_applies_scd2_and_type1_updates(spark, tmp_path):
    root = tmp_path / "repo"
    first_manifest = _make_bronze_batch(spark, root, batch_id="BATCH-1")
    silver.process_batch(first_manifest, spark, **_silver_kwargs(root))

    updated_rows = _base_rows()
    updated_rows["patients"] = [
        ["P1", "Synthetic Patient 1", "1990-01-01", "Pune", "2025-01-01", "HMS", "2026-02-01 10:00:00"],
        ["P2", "Synthetic Patient 2", "1995-05-05", "Mumbai", "2025-02-01", "PARTNER", "2026-02-01 11:00:00"],
    ]
    updated_rows["appointments"] = [
        ["A1", "P1", "C1", "2026-01-02 10:00:00", "CANCELLED", "APP", "2026-02-01 12:00:00"],
    ]
    updated_rows["billing"] = [
        ["B1", "V1", "2026-01-02", "1200", "100", "1100", "ISSUED", "2026-02-01 13:00:00"],
    ]
    updated_rows["payments"] = [
        ["PY1", "B1", "2026-01-02 13:00:00", "900", "SUCCESS", "REF1"],
    ]

    second_manifest = _make_bronze_batch(spark, root, batch_id="BATCH-2", rows_by_dataset=updated_rows)
    result = silver.process_batch(second_manifest, spark, **_silver_kwargs(root))

    assert result["status"] == "SUCCESS"
    by_name = {entry["dataset"]: entry for entry in result["datasets"]}
    assert by_name["patients"]["silver_row_count"] == 2
    assert by_name["patients"]["history_row_count"] == 3
    assert by_name["patients"]["cdc_applied"] == 2

    assert by_name["billing"]["silver_row_count"] == 1
    assert by_name["billing"]["history_row_count"] == 2
    assert by_name["billing"]["cdc_applied"] == 1

    # Verify SCD2 current and historical lookup reuse works directly on Silver tables.
    patients_path = str(root / "data/silver/delta/patients")
    assert cdc.current_view(spark, patients_path).filter("patient_id = 'P1'").first()["city"] == "Pune"
    assert cdc.historical_view(spark, patients_path, "2026-01-15T10:00:00").filter("patient_id = 'P1'").first()["city"] == "Bengaluru"

    # Verify Type 1 monotonic update on appointments.
    appointments_df = spark.read.format("delta").load(str(root / "data/silver/delta/appointments"))
    assert appointments_df.count() == 1
    assert appointments_df.first()["appointment_status"] == "CANCELLED"

    # Replay Batch 2 to confirm idempotency.
    replay = silver.process_batch(second_manifest, spark, **_silver_kwargs(root))
    replay_by_name = {entry["dataset"]: entry for entry in replay["datasets"]}
    assert replay_by_name["patients"]["history_row_count"] == 3
    assert replay_by_name["billing"]["history_row_count"] == 2
    assert replay_by_name["patients"]["cdc_status"] == "NO_CHANGES"


def test_silver_quarantines_critical_quality_failure_and_blocks_gold(spark, tmp_path):
    root = tmp_path / "repo"
    rows = _base_rows()
    rows["patients"].append(
        ["P_BAD", "Bad Date Patient", "2026-01-01", "Delhi", "2025-01-01", "HMS", "2026-01-05 10:00:00"]
    )
    rows["billing"].append(
        ["B_BAD", "V1", "2026-01-02", "1000", "200", "900", "ISSUED", "2026-01-02 12:00:00"]
    )
    bronze_manifest = _make_bronze_batch(spark, root, batch_id="BATCH-BAD", rows_by_dataset=rows)

    result = silver.process_batch(bronze_manifest, spark, **_silver_kwargs(root))

    assert result["status"] == "SUCCESS"
    assert result["quality_gate"] == "BLOCK"
    assert result["gold_allowed"] is False

    by_name = {entry["dataset"]: entry for entry in result["datasets"]}
    assert by_name["patients"]["accepted_count"] == 1
    assert by_name["patients"]["rejected_count"] == 1
    assert by_name["patients"]["quality_gate"] == "BLOCK"
    assert by_name["billing"]["accepted_count"] == 1
    assert by_name["billing"]["rejected_count"] == 1
    assert by_name["billing"]["quality_gate"] == "BLOCK"

    quarantine_lines = (root / result["quarantine_path"]).read_text(encoding="utf-8").splitlines()
    assert len(quarantine_lines) == 2
    reasons = [json.loads(line)["reasons"] for line in quarantine_lines]
    assert any("INVALID_PATIENT_DATE_ORDER" in r for r in reasons)
    assert any("NET_AMOUNT_MISMATCH" in r for r in reasons)

    # Invalid records must not enter Silver Delta tables.
    patients_df = spark.read.format("delta").load(str(root / "data/silver/delta/patients"))
    assert patients_df.filter("patient_id = 'P_BAD'").count() == 0


def test_silver_preflight_blocks_missing_or_mismatched_bronze_before_writes(spark, tmp_path):
    root = tmp_path / "repo"
    bronze_manifest = _make_bronze_batch(spark, root)
    bronze_manifest["datasets"][0]["row_count"] = 999

    with pytest.raises(ValueError, match="row count mismatch"):
        silver.process_batch(bronze_manifest, spark, **_silver_kwargs(root))

    assert not (root / "data/silver/delta").exists()
    assert not (root / "reports/silver").exists()
    assert not (root / "reports/quality").exists()


def test_silver_partial_failure_retry_recovers_without_duplicates(spark, tmp_path, monkeypatch):
    root = tmp_path / "repo"
    bronze_manifest = _make_bronze_batch(spark, root, batch_id="BATCH-RETRY")
    kwargs = _silver_kwargs(root)
    original_writer = silver._write_type1_dataset
    calls = {"count": 0}

    def fail_on_second_type1(*args, **kwargs_inner):
        calls["count"] += 1
        if calls["count"] == 2:
            raise RuntimeError("injected silver write failure")
        return original_writer(*args, **kwargs_inner)

    monkeypatch.setattr(silver, "_write_type1_dataset", fail_on_second_type1)
    with pytest.raises(RuntimeError, match="injected silver write failure"):
        silver.process_batch(bronze_manifest, spark, **kwargs)

    failed = json.loads((root / "reports/silver/silver_BATCH-RETRY.json").read_text())
    assert failed["status"] == "FAILED"
    assert failed["gold_allowed"] is False

    monkeypatch.setattr(silver, "_write_type1_dataset", original_writer)
    recovered = silver.process_batch(bronze_manifest, spark, **kwargs)
    assert recovered["status"] == "SUCCESS"
    assert recovered["gold_allowed"] is True
    for entry in recovered["datasets"]:
        assert entry["silver_row_count"] == 1
        assert entry["history_row_count"] == 1


def test_latest_successful_bronze_manifest_selection(tmp_path):
    manifest_dir = tmp_path / "bronze"
    manifest_dir.mkdir()
    datasets_template = [
        {"dataset": name, "batch_id": "OLD", "status": "SUCCESS", "delta_path": f"data/bronze/delta/{name}"}
        for name in quality.SCHEMAS
    ]
    old = {
        "batch_id": "OLD",
        "status": "SUCCESS",
        "finished_at": "2026-12-29T08:00:00+00:00",
        "datasets": datasets_template,
    }
    new_datasets = [dict(d, batch_id="NEW") for d in datasets_template]
    new = {
        "batch_id": "NEW",
        "status": "SUCCESS",
        "finished_at": "2026-12-29T10:30:00+02:00",  # 08:30 UTC > 08:00 UTC
        "datasets": new_datasets,
    }
    (manifest_dir / "bronze_OLD.json").write_text(json.dumps(old), encoding="utf-8")
    (manifest_dir / "bronze_NEW.json").write_text(json.dumps(new), encoding="utf-8")
    (manifest_dir / "bronze_FAILED.json").write_text(json.dumps({"status": "FAILED"}), encoding="utf-8")

    path, selected = silver.latest_successful_bronze_manifest(manifest_dir)
    assert path.name == "bronze_NEW.json"
    assert selected["batch_id"] == "NEW"


def test_silver_partial_incremental_validates_against_existing_silver_parents(spark, tmp_path):
    root = tmp_path / "repo"
    base_manifest = _make_bronze_batch(spark, root, batch_id="BATCH-BASE")
    silver.process_batch(base_manifest, spark, **_silver_kwargs(root))

    # Partial incremental batch omits clinics and visits; FKs must resolve against Silver.
    inc_rows = {
        "patients": [
            ["P2", "New Patient 2", "1995-03-03", "Hyderabad", "2026-02-01", "HMS", "2026-02-01 10:00:00"],
        ],
        "clinics": [],
        "appointments": [
            ["A2", "P2", "C1", "2026-02-02 10:00:00", "SCHEDULED", "ONLINE", "2026-02-02 10:00:00"],
        ],
        "visits": [],
        "billing": [
            ["B1", "V1", "2026-01-02", "1000.00", "200.00", "800.00", "ISSUED", "2026-02-02 12:00:00"],
        ],
        "payments": [],
    }
    inc_manifest = _make_bronze_batch(spark, root, batch_id="BATCH-INC", rows_by_dataset=inc_rows)
    result = silver.process_batch(inc_manifest, spark, **_silver_kwargs(root))

    assert result["status"] == "SUCCESS"
    assert result["quality_gate"] == "PASS"
    assert result["gold_allowed"] is True
    by_name = {entry["dataset"]: entry for entry in result["datasets"]}
    assert by_name["patients"]["silver_row_count"] == 2
    assert by_name["appointments"]["silver_row_count"] == 2
    assert by_name["billing"]["silver_row_count"] == 1
    assert by_name["billing"]["history_row_count"] == 2
    assert by_name["billing"]["cdc_checkpoint_path"] is not None


def test_silver_type1_rerun_preserves_timestamp_and_blocks_stale_update(spark, tmp_path):
    root = tmp_path / "repo"
    base_manifest = _make_bronze_batch(spark, root, batch_id="BATCH-1")
    silver.process_batch(base_manifest, spark, **_silver_kwargs(root))

    appt_path = str(root / "data/silver/delta/appointments")
    initial_processed_at = spark.read.format("delta").load(appt_path).first()["silver_processed_at"]

    # Rerun same batch -> silver_processed_at must not mutate.
    silver.process_batch(base_manifest, spark, **_silver_kwargs(root))
    after_rerun_processed_at = spark.read.format("delta").load(appt_path).first()["silver_processed_at"]
    assert after_rerun_processed_at == initial_processed_at

    # Older update for A1 must not overwrite newer COMPLETED state.
    stale_rows = _base_rows()
    stale_rows["appointments"] = [
        ["A1", "P1", "C1", "2026-01-02 10:00:00", "SCHEDULED", "APP", "2026-01-01 09:00:00"],
    ]
    stale_rows["billing"] = [
        ["B1", "V1", "2026-01-02", "1000.00", "100.00", "900.00", "ISSUED", "2026-01-02 12:00:00"],
    ]
    stale_manifest = _make_bronze_batch(spark, root, batch_id="BATCH-STALE", rows_by_dataset=stale_rows)
    result = silver.process_batch(stale_manifest, spark, **_silver_kwargs(root))

    assert spark.read.format("delta").load(appt_path).first()["appointment_status"] == "COMPLETED"
    # Cosmetic billing decimal formatting ("1000.00" vs "1000") must not create a spurious SCD2 version.
    by_name = {entry["dataset"]: entry for entry in result["datasets"]}
    assert by_name["billing"]["cdc_status"] == "NO_CHANGES"
    assert by_name["billing"]["history_row_count"] == 1


def test_silver_failed_manifest_retains_quality_artifacts(spark, tmp_path, monkeypatch):
    root = tmp_path / "repo"
    bronze_manifest = _make_bronze_batch(spark, root, batch_id="BATCH-FAIL-AFTER-Q")

    def boom(*args, **kwargs):
        raise RuntimeError("injected write crash")

    monkeypatch.setattr(silver, "_write_type1_dataset", boom)
    with pytest.raises(RuntimeError, match="injected write crash"):
        silver.process_batch(bronze_manifest, spark, **_silver_kwargs(root))

    failed = json.loads((root / "reports/silver/silver_BATCH-FAIL-AFTER-Q.json").read_text())
    assert failed["status"] == "FAILED"
    assert failed["quality_gate"] == "PASS"
    assert failed["gold_allowed"] is False
    assert failed["quality_summary_path"] is not None
    assert failed["quarantine_path"] is not None
