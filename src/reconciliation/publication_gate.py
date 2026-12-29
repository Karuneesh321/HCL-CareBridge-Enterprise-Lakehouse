
import json
from pathlib import Path
from datetime import datetime, timezone

from src.reconciliation.reconcile_ingestion import reconcile_dataset
from src.reconciliation.quality_scorecard import evaluate_dataset

ROOT = Path(__file__).resolve().parents[2]


def evaluate_publication_gate(
    batch,
    downstream_checks=None
):
    reasons = []
    checks = []

    if batch.get("status") != "SUCCESS":
        reasons.append("Ingestion batch failed")

    if not batch.get("datasets"):
        reasons.append("No dataset reports available")

    for report in batch.get("datasets", []):

        name = report["dataset"]

        try:
            reconciliation, _ = reconcile_dataset(report)
            quality = evaluate_dataset(report)

            reconciliation_passed = (
                reconciliation["status"] == "PASSED"
            )

            quality_passed = quality["status"] in (
                "PASSED", "NO_NEW_DATA"
            )

            checks.append({
                "dataset": name,
                "reconciliation": reconciliation["status"],
                "quality": quality["status"]
            })

            if not reconciliation_passed:
                reasons.append(
                    f"{name}: reconciliation failed"
                )

            if not quality_passed:
                reasons.append(
                    f"{name}: quality validation failed"
                )

        except Exception as error:
            reasons.append(f"{name}: {error}")

    required_checks = [
        "silver_reconciliation",
        "critical_quality",
        "gold_reconciliation"
    ]

    downstream_checks = downstream_checks or {}

    pending = []

    for check in required_checks:

        status = downstream_checks.get(check)

        if status is None:
            pending.append(check)

        elif status != "PASSED":
            reasons.append(f"{check}: {status}")

    if reasons:
        status = "BLOCKED"
    elif pending:
        status = "PENDING_INTEGRATION"
    else:
        status = "APPROVED"

    return {
        "batch_id": batch["batch_id"],
        "evaluated_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "status": status,
        "publish_allowed": status == "APPROVED",
        "blocking_reasons": reasons,
        "pending_checks": pending,
        "dataset_checks": checks
    }


def run_publication_gate():

    reports = ROOT / "reports/ingestion"
    output = ROOT / "reports/reconciliation"

    output.mkdir(parents=True, exist_ok=True)

    batches = list(reports.glob("batch_*.json"))

    if not batches:
        raise FileNotFoundError(
            "No ingestion batch reports found"
        )

    results = []

    for path in batches:

        with path.open(encoding="utf-8") as file:
            batch = json.load(file)

        results.append(
            evaluate_publication_gate(batch)
        )

    with (output / "publication_gate.json").open(
        "w", encoding="utf-8"
    ) as file:
        json.dump(results, file, indent=4)

    print("\nCAREBRIDGE PUBLICATION GATE")
    print("-" * 60)

    for result in results:
        print(f"Batch: {result['batch_id']}")
        print(f"Status: {result['status']}")
        print(f"Publish allowed: {result['publish_allowed']}")
        print(f"Blocking reasons: {result['blocking_reasons']}")
        print(f"Pending checks: {result['pending_checks']}")
        print("-" * 60)

    return results


if __name__ == "__main__":
    run_publication_gate()
