
import pandas as pd
import pytest

from src.ingestion import ingest
from src.reconciliation import reconcile_ingestion as recon
from src.reconciliation import quality_scorecard as quality


@pytest.fixture
def batch(tmp_path, monkeypatch):

    monkeypatch.setattr(ingest, "ROOT", tmp_path)
    monkeypatch.setattr(recon, "ROOT", tmp_path)
    monkeypatch.setattr(quality, "ROOT", tmp_path)

    source = tmp_path / "data/source"
    source.mkdir(parents=True)

    df = pd.DataFrame({
        "bill_id": ["BL001", "BL002", "BL003"],
        "gross_amount": [1000, 2000, 3000],
        "discount_amount": [100, 200, 300],
        "net_amount": [900, 1800, 2700],
        "updated_at": [
            "2026-01-01 10:00:00",
            "2026-01-02 10:00:00",
            "2026-01-03 10:00:00"
        ]
    })

    df.to_csv(source / "billing.csv", index=False)

    config = {
        "source_root": "data/source",
        "bronze_root": "data/bronze",
        "max_retries": 1,
        "retry_delay_seconds": 0
    }

    dataset = {
        "name": "billing",
        "path": "billing.csv",
        "format": "csv",
        "primary_key": "bill_id",
        "load_type": "incremental",
        "watermark_column": "updated_at"
    }

    report = ingest.ingest_dataset(
        dataset, config, "TEST_BATCH", {}
    )

    assert report["status"] == "SUCCESS"

    return tmp_path, report


def test_count_reconciliation(batch):
    _, report = batch
    result, _ = recon.reconcile_dataset(report)

    assert result["count_status"] == "PASSED"
    assert result["count_difference"] == 0


def test_financial_reconciliation(batch):
    _, report = batch
    result, financial = recon.reconcile_dataset(report)

    assert result["financial_status"] == "PASSED"
    assert all(r["status"] == "PASSED" for r in financial)


def test_checksum_reconciliation(batch):
    _, report = batch
    result, _ = recon.reconcile_dataset(report)

    assert result["checksum_status"] == "PASSED"


def test_missing_record_detection(batch):
    root, report = batch
    path = root / report["bronze_path"]

    df = pd.read_csv(path)
    df.iloc[:-1].to_csv(path, index=False)

    result, _ = recon.reconcile_dataset(report)

    assert result["status"] == "FAILED"
    assert result["count_difference"] == 1


def test_financial_mismatch_detection(batch):
    root, report = batch
    path = root / report["bronze_path"]

    df = pd.read_csv(path)
    df.loc[0, "net_amount"] = 500
    df.to_csv(path, index=False)

    result, _ = recon.reconcile_dataset(report)

    assert result["financial_status"] == "FAILED"
    assert result["status"] == "FAILED"


def test_checksum_mismatch_detection(batch):
    root, report = batch

    path = (
        (root / report["bronze_path"]).parent
        / "original_billing.csv"
    )

    with path.open("a") as file:
        file.write("\n")

    result, _ = recon.reconcile_dataset(report)

    assert result["checksum_status"] == "FAILED"
    assert result["status"] == "FAILED"


def test_clean_quality_score(batch):
    _, report = batch
    result = quality.evaluate_dataset(report)

    assert result["quality_score"] == 100
    assert result["accepted_records"] == 3
    assert result["rejected_records"] == 0


def test_duplicate_detection(batch):
    root, report = batch
    path = root / report["bronze_path"]

    df = pd.read_csv(path)
    pd.concat([df, df.iloc[[0]]]).to_csv(
        path, index=False
    )

    result = quality.evaluate_dataset(report)

    assert result["duplicate_records"] == 1
    assert result["rejected_records"] == 1
    assert result["status"] == "FAILED"


def test_null_key_detection(batch):
    root, report = batch
    path = root / report["bronze_path"]

    df = pd.read_csv(path)
    df.loc[0, "bill_id"] = None
    df.to_csv(path, index=False)

    result = quality.evaluate_dataset(report)

    assert result["null_keys"] == 1
    assert result["status"] == "FAILED"


def test_negative_amount_detection(batch):
    root, report = batch
    path = root / report["bronze_path"]

    df = pd.read_csv(path)
    df.loc[0, "net_amount"] = -100
    df.to_csv(path, index=False)

    result = quality.evaluate_dataset(report)

    assert result["invalid_financial_records"] == 1
    assert result["status"] == "FAILED"


def test_incorrect_billing_calculation(batch):
    root, report = batch
    path = root / report["bronze_path"]

    df = pd.read_csv(path)
    df.loc[0, "net_amount"] = 800
    df.to_csv(path, index=False)

    result = quality.evaluate_dataset(report)

    assert result["invalid_financial_records"] == 1


def test_corrected_rerun(batch):
    root, report = batch
    path = root / report["bronze_path"]

    original = pd.read_csv(path)

    corrupted = original.copy()
    corrupted.loc[0, "net_amount"] = 500
    corrupted.to_csv(path, index=False)

    failed, _ = recon.reconcile_dataset(report)
    assert failed["status"] == "FAILED"

    original.to_csv(path, index=False)

    recovered, _ = recon.reconcile_dataset(report)

    assert recovered["status"] == "PASSED"
    assert recovered["bronze_count"] == 3
def test_legacy_windows_manifest_paths(batch):
    _, report = batch

    legacy_report = report.copy()

    for field in ["source_file", "bronze_path"]:
        legacy_report[field] = (
            report[field].replace("/", "\\")
        )

    result, _ = recon.reconcile_dataset(
        legacy_report
    )

    assert result["status"] == "PASSED"

    score = quality.evaluate_dataset(legacy_report)

    assert score["status"] == "PASSED"
    assert score["accepted_records"] == 3