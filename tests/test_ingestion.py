
import json
import pandas as pd
import pytest

from src.ingestion import ingest


@pytest.fixture
def environment(tmp_path, monkeypatch):

    monkeypatch.setattr(ingest, "ROOT", tmp_path)

    source = tmp_path / "data/source"
    source.mkdir(parents=True)

    config = {
        "source_root": "data/source",
        "bronze_root": "data/bronze",
        "metadata_root": "reports/ingestion",
        "max_retries": 3,
        "retry_delay_seconds": 0,
        "datasets": [
            {
                "name": "patients",
                "path": "patients.csv",
                "format": "csv",
                "primary_key": "patient_id",
                "load_type": "incremental",
                "watermark_column": "updated_at"
            }
        ]
    }

    monkeypatch.setattr(
        ingest, "load_config", lambda: config
    )

    pd.DataFrame({
        "patient_id": ["PT001", "PT002"],
        "updated_at": [
            "2026-01-01 10:00:00",
            "2026-01-02 10:00:00"
        ]
    }).to_csv(source / "patients.csv", index=False)

    return tmp_path, config


def test_full_load(environment):
    result = ingest.run_ingestion()

    assert result["status"] == "SUCCESS"
    assert result["total_rows_written"] == 2


def test_duplicate_replay(environment):
    ingest.run_ingestion()
    result = ingest.run_ingestion()

    assert result["total_rows_written"] == 0


def test_incremental_load(environment):
    root, _ = environment

    ingest.run_ingestion()

    path = root / "data/source/patients.csv"
    df = pd.read_csv(path)

    new_record = pd.DataFrame({
        "patient_id": ["PT003"],
        "updated_at": ["2026-01-03 10:00:00"]
    })

    pd.concat([df, new_record]).to_csv(
        path, index=False
    )

    result = ingest.run_ingestion()

    assert result["total_rows_written"] == 1


def test_batch_id(environment):
    result = ingest.run_ingestion()

    assert len(result["batch_id"]) == 32


def test_unique_batch_ids(environment):
    first = ingest.run_ingestion()
    second = ingest.run_ingestion()

    assert first["batch_id"] != second["batch_id"]


def test_checksum(environment):
    root, _ = environment

    result = ingest.run_ingestion()
    report = result["datasets"][0]

    source = root / "data/source/patients.csv"

    assert report["checksum"] == (
        ingest.calculate_checksum(source)
    )


def test_bronze_output(environment):
    root, _ = environment

    result = ingest.run_ingestion()
    report = result["datasets"][0]

    path = root / report["bronze_path"]

    assert path.exists()
    assert len(pd.read_csv(path)) == 2


def test_ingestion_metadata(environment):
    root, _ = environment

    result = ingest.run_ingestion()

    df = pd.read_csv(
        root / result["datasets"][0]["bronze_path"]
    )

    assert "batch_id" in df.columns
    assert "ingestion_time" in df.columns
    assert "source_file" in df.columns
    assert df["ingestion_time"].notna().all()


def test_watermark_created(environment):
    root, _ = environment

    ingest.run_ingestion()

    path = root / "reports/ingestion/watermarks.json"

    assert path.exists()

    watermarks = json.loads(path.read_text())

    assert "patients" in watermarks


def test_missing_source_failure(environment):
    root, _ = environment

    (root / "data/source/patients.csv").unlink()

    result = ingest.run_ingestion()

    assert result["status"] == "FAILED"


def test_bounded_retries(environment):
    root, _ = environment

    (root / "data/source/patients.csv").unlink()

    result = ingest.run_ingestion()

    assert result["datasets"][0]["attempts"] == 3


def test_schema_drift(environment):
    root, _ = environment

    path = root / "data/source/patients.csv"

    df = pd.read_csv(path)
    df.rename(
        columns={"patient_id": "patient_code"}
    ).to_csv(path, index=False)

    result = ingest.run_ingestion()

    assert result["status"] == "FAILED"
    assert "Missing required column" in (
        result["datasets"][0]["error"]
    )


def test_invalid_timestamp(environment):
    root, _ = environment

    path = root / "data/source/patients.csv"

    df = pd.read_csv(path)
    df.loc[0, "updated_at"] = "invalid-date"
    df.to_csv(path, index=False)

    result = ingest.run_ingestion()

    assert result["status"] == "FAILED"


def test_watermark_failure_recovery(environment):
    root, config = environment

    ingest.run_ingestion()

    watermark_path = (
        root / "reports/ingestion/watermarks.json"
    )

    original = watermark_path.read_text()

    path = root / "data/source/patients.csv"

    df = pd.read_csv(path)
    df.loc[0, "updated_at"] = "2026-01-04 10:00:00"
    df.to_csv(path, index=False)

    missing = config["datasets"][0].copy()
    missing["name"] = "missing_dataset"
    missing["path"] = "missing.csv"

    config["datasets"].append(missing)

    failed = ingest.run_ingestion()

    assert failed["status"] == "FAILED"
    assert watermark_path.read_text() == original

    # Recover by removing the failed source
    config["datasets"].pop()

    recovered = ingest.run_ingestion()

    assert recovered["status"] == "SUCCESS"
    assert recovered["total_rows_written"] == 1


def test_audit_report(environment):
    root, _ = environment

    result = ingest.run_ingestion()

    path = (
        root / "reports/ingestion"
        / f"batch_{result['batch_id']}.json"
    )

    assert path.exists()

    report = json.loads(path.read_text())

    assert report["status"] == "SUCCESS"
    assert report["total_rows_written"] == 2
def test_portable_manifest_paths(environment):
    root, _ = environment

    result = ingest.run_ingestion()
    report = result["datasets"][0]

    assert report["status"] == "SUCCESS"

    for field in ["source_file", "bronze_path"]:
        path = report[field]

        assert "\\" not in path
        assert not path.startswith("/")
        assert (root / path).exists()

    assert report["source_file"] == (
        "data/source/patients.csv"
    )

    assert report["bronze_path"].startswith(
        "data/bronze/"
    )