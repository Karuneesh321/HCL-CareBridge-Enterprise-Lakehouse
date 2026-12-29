
import json
from pathlib import Path
from datetime import datetime, timezone
from decimal import Decimal

import pandas as pd

from src.ingestion.ingest import calculate_checksum

ROOT = Path(__file__).resolve().parents[2]

INGESTION_REPORTS = ROOT / "reports" / "ingestion"
OUTPUT = ROOT / "reports" / "reconciliation"

FINANCIAL_COLUMNS = {
    "billing": [
        "gross_amount",
        "discount_amount",
        "net_amount"
    ],
    "payments": ["payment_amount"]
}


def financial_total(df, column):
    return sum(
        (Decimal(str(value)) for value in df[column]),
        Decimal("0")
    ).quantize(Decimal("0.01"))


def reconcile_dataset(report):

    name = report["dataset"]

    result = {
        "batch_id": report["batch_id"],
        "dataset": name,
        "source_count": report["rows_read"],
        "skipped_count": report["rows_skipped"],
        "expected_count": 0,
        "bronze_count": 0,
        "count_difference": None,
        "count_status": "FAILED",
        "checksum_status": "FAILED",
        "financial_status": "NOT_APPLICABLE",
        "status": "FAILED",
        "error": None
    }

    financial_results = []

    try:
        if report["status"] != "SUCCESS":
            raise ValueError("Ingestion failed")

        bronze_path = ROOT / report["bronze_path"].replace("\\", "/")

        original_path = (
            bronze_path.parent
            / f"original_{Path(report['source_file'].replace(chr(92), '/')).name}"
        )

        source = pd.read_csv(original_path)
        bronze = pd.read_csv(bronze_path)

        expected = source.copy()

        watermark_columns = {
            "patients": "updated_at",
            "appointments": "updated_at",
            "billing": "updated_at"
        }

        if (
            report["load_type"] == "incremental"
            and report["old_watermark"]
        ):
            column = watermark_columns[name]

            timestamps = pd.to_datetime(
                source[column], utc=True, errors="raise"
            )

            expected = source.loc[
                timestamps > pd.Timestamp(
                    report["old_watermark"]
                )
            ].copy()

        result["expected_count"] = len(expected)
        result["bronze_count"] = len(bronze)

        difference = len(expected) - len(bronze)

        result["count_difference"] = difference

        count_valid = (
            difference == 0
            and len(source) == report["rows_read"]
            and len(bronze) == report["rows_written"]
            and len(source) - len(expected)
            == report["rows_skipped"]
        )

        result["count_status"] = (
            "PASSED" if count_valid else "FAILED"
        )

        checksum_valid = (
            calculate_checksum(original_path)
            == report["checksum"]
        )

        result["checksum_status"] = (
            "PASSED" if checksum_valid else "FAILED"
        )

        financial_valid = True

        for column in FINANCIAL_COLUMNS.get(name, []):

            source_total = financial_total(
                expected, column
            )

            target_total = financial_total(
                bronze, column
            )

            amount_difference = (
                source_total - target_total
            )

            passed = amount_difference == 0

            financial_valid = financial_valid and passed

            financial_results.append({
                "batch_id": report["batch_id"],
                "dataset": name,
                "metric": column,
                "source_total": str(source_total),
                "target_total": str(target_total),
                "difference": str(amount_difference),
                "status": "PASSED" if passed else "FAILED"
            })

        if name in FINANCIAL_COLUMNS:
            result["financial_status"] = (
                "PASSED" if financial_valid else "FAILED"
            )

        result["status"] = (
            "PASSED"
            if count_valid and checksum_valid
            and financial_valid
            else "FAILED"
        )

    except Exception as error:
        result["error"] = str(error)

    return result, financial_results


def run_reconciliation():

    OUTPUT.mkdir(parents=True, exist_ok=True)

    count_reports = []
    financial_reports = []

    batch_files = sorted(
        INGESTION_REPORTS.glob("batch_*.json")
    )

    if not batch_files:
        raise FileNotFoundError(
            "No ingestion batch reports found"
        )

    for path in batch_files:

        with path.open("r", encoding="utf-8") as file:
            batch = json.load(file)

        for dataset in batch["datasets"]:

            result, financial = reconcile_dataset(
                dataset
            )

            count_reports.append(result)
            financial_reports.extend(financial)

    counts = pd.DataFrame(count_reports)
    finances = pd.DataFrame(financial_reports)

    counts.to_csv(
        OUTPUT / "count_reconciliation.csv",
        index=False
    )

    finances.to_csv(
        OUTPUT / "financial_reconciliation.csv",
        index=False
    )

    passed = int(
        (counts["status"] == "PASSED").sum()
    )

    failed = len(counts) - passed

    summary = {
        "generated_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "total_batches": len(batch_files),
        "dataset_checks": len(counts),
        "passed": passed,
        "failed": failed,
        "status": "PASSED" if failed == 0 else "FAILED"
    }

    with (OUTPUT / "reconciliation_summary.json").open(
        "w", encoding="utf-8"
    ) as file:
        json.dump(summary, file, indent=4)

    print("\nCAREBRIDGE RECONCILIATION")
    print("-" * 50)
    print(f"Batches checked: {len(batch_files)}")
    print(f"Dataset checks: {len(counts)}")
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")
    print(f"Overall status: {summary['status']}")
    print(f"Reports saved to: {OUTPUT}")

    return summary


if __name__ == "__main__":
    result = run_reconciliation()

    if result["status"] != "PASSED":
        raise SystemExit(1)
