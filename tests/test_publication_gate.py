
import pytest

from src.reconciliation import publication_gate as gate


@pytest.fixture
def batch(monkeypatch):

    monkeypatch.setattr(
        gate,
        "reconcile_dataset",
        lambda report: ({"status": "PASSED"}, [])
    )

    monkeypatch.setattr(
        gate,
        "evaluate_dataset",
        lambda report: {"status": "PASSED"}
    )

    return {
        "batch_id": "TEST_BATCH",
        "status": "SUCCESS",
        "datasets": [
            {"dataset": "billing", "status": "SUCCESS"}
        ]
    }


@pytest.fixture
def downstream():
    return {
        "silver_reconciliation": "PASSED",
        "critical_quality": "PASSED",
        "gold_reconciliation": "PASSED"
    }


def test_pending_integration(batch):
    result = gate.evaluate_publication_gate(batch)

    assert result["status"] == "PENDING_INTEGRATION"
    assert result["publish_allowed"] is False


def test_successful_publication(batch, downstream):
    result = gate.evaluate_publication_gate(
        batch, downstream
    )

    assert result["status"] == "APPROVED"
    assert result["publish_allowed"] is True


def test_failed_ingestion(batch, downstream):
    batch["status"] = "FAILED"

    result = gate.evaluate_publication_gate(
        batch, downstream
    )

    assert result["status"] == "BLOCKED"
    assert result["publish_allowed"] is False


def test_financial_mismatch(batch, downstream, monkeypatch):

    monkeypatch.setattr(
        gate,
        "reconcile_dataset",
        lambda report: ({"status": "FAILED"}, [])
    )

    result = gate.evaluate_publication_gate(
        batch, downstream
    )

    assert result["status"] == "BLOCKED"
    assert result["publish_allowed"] is False


def test_quality_failure(batch, downstream, monkeypatch):

    monkeypatch.setattr(
        gate,
        "evaluate_dataset",
        lambda report: {"status": "FAILED"}
    )

    result = gate.evaluate_publication_gate(
        batch, downstream
    )

    assert result["status"] == "BLOCKED"


def test_silver_failure(batch, downstream):
    downstream["silver_reconciliation"] = "FAILED"

    result = gate.evaluate_publication_gate(
        batch, downstream
    )

    assert result["publish_allowed"] is False


def test_gold_failure(batch, downstream):
    downstream["gold_reconciliation"] = "FAILED"

    result = gate.evaluate_publication_gate(
        batch, downstream
    )

    assert result["status"] == "BLOCKED"


def test_critical_quality_failure(batch, downstream):
    downstream["critical_quality"] = "FAILED"

    result = gate.evaluate_publication_gate(
        batch, downstream
    )

    assert result["status"] == "BLOCKED"


def test_empty_batch(batch, downstream):
    batch["datasets"] = []

    result = gate.evaluate_publication_gate(
        batch, downstream
    )

    assert result["status"] == "BLOCKED"


def test_recovery_after_correction(batch, downstream):

    downstream["gold_reconciliation"] = "FAILED"

    failed = gate.evaluate_publication_gate(
        batch, downstream
    )

    assert failed["publish_allowed"] is False

    downstream["gold_reconciliation"] = "PASSED"

    recovered = gate.evaluate_publication_gate(
        batch, downstream
    )

    assert recovered["publish_allowed"] is True
    assert recovered["status"] == "APPROVED"
