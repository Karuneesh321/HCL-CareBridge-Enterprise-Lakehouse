import pytest

from src.cdc_quality_recovery.integration import (
    evaluate_combined_gate
)


@pytest.fixture
def inputs():
    return {
        "ingestion_gate": {
            "batch_id": "BATCH_001",
            "status": "PASS",
            "publish_allowed": True,
            "blocking_reasons": [],
            "pending_checks": []
        },
        "quality_summary": {
            "batch_id": "BATCH_001",
            "gold_allowed": True
        },
        "cdc_manifest": {
            "batch_id": "BATCH_001",
            "status": "SUCCESS",
            "gold_allowed": True
        },
        "reconciliation_passed": True
    }


def test_all_checks_pass(inputs):
    assert evaluate_combined_gate(
        **inputs
    )["publish_allowed"]


def test_ingestion_failure(inputs):
    inputs["ingestion_gate"]["publish_allowed"] = False

    assert not evaluate_combined_gate(
        **inputs
    )["publish_allowed"]


def test_critical_quality_failure(inputs):
    inputs["quality_summary"]["gold_allowed"] = False

    assert not evaluate_combined_gate(
        **inputs
    )["publish_allowed"]


def test_cdc_failure(inputs):
    inputs["cdc_manifest"]["status"] = "FAILED"

    assert not evaluate_combined_gate(
        **inputs
    )["publish_allowed"]


def test_reconciliation_failure(inputs):
    inputs["reconciliation_passed"] = False

    assert not evaluate_combined_gate(
        **inputs
    )["publish_allowed"]


def test_pending_checks_block_publication(inputs):
    inputs["ingestion_gate"]["pending_checks"] = [
        "SILVER_VALIDATION"
    ]

    assert not evaluate_combined_gate(
        **inputs
    )["publish_allowed"]


def test_batch_id_mismatch(inputs):
    inputs["cdc_manifest"]["batch_id"] = "WRONG_BATCH"

    assert not evaluate_combined_gate(
        **inputs
    )["publish_allowed"]


def test_missing_cdc_manifest(inputs):
    inputs["cdc_manifest"] = None

    assert not evaluate_combined_gate(
        **inputs
    )["publish_allowed"]


def test_full_load_without_cdc(inputs):
    inputs["cdc_manifest"] = None

    assert evaluate_combined_gate(
        **inputs, load_type="FULL"
    )["publish_allowed"]
