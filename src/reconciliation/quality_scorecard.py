
import json
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
REPORTS = ROOT / "reports" / "ingestion"
OUTPUT = ROOT / "reports" / "quality_scorecard"

PRIMARY_KEYS = {
    "patients": "patient_id",
    "appointments": "appointment_id",
    "visits": "visit_id",
    "billing": "bill_id",
    "payments": "payment_id",
    "clinics": "clinic_id"
}

FINANCIAL_COLUMNS = {
    "billing": [
        "gross_amount",
        "discount_amount",
        "net_amount"
    ],
    "payments": ["payment_amount"]
}


def evaluate_dataset(report):

    name = report["dataset"]

    result = {
        "batch_id": report["batch_id"],
        "dataset": name,
        "source_records": report["rows_read"],
        "skipped_records": report["rows_skipped"],
        "total_records": 0,
        "accepted_records": 0,
        "rejected_records": 0,
        "duplicate_records": 0,
        "null_keys": 0,
        "invalid_financial_records": 0,
        "late_arriving_records": None,
        "quality_score": None,
        "status": "FAILED"
    }

    if report["status"] != "SUCCESS":
        return result

    df = pd.read_csv(
    ROOT / report["bronze_path"].replace("\\", "/")
)

    key = PRIMARY_KEYS[name]

    null_keys = (
        df[key].isna()
        | df[key].astype(str).str.strip().eq("")
    )

    duplicates = df.duplicated(
        subset=[key], keep="first"
    )

    invalid_financial = pd.Series(
        False, index=df.index
    )

    for column in FINANCIAL_COLUMNS.get(name, []):
        values = pd.to_numeric(
            df[column], errors="coerce"
        )

        invalid_financial |= (
            values.isna() | (values < 0)
        )

    if name == "billing":
        gross = pd.to_numeric(
            df["gross_amount"], errors="coerce"
        )
        discount = pd.to_numeric(
            df["discount_amount"], errors="coerce"
        )
        net = pd.to_numeric(
            df["net_amount"], errors="coerce"
        )

        invalid_financial |= (
            (gross - discount - net).abs() > 0.01
        )

    rejected = (
        null_keys | duplicates | invalid_financial
    )

    total = len(df)
    rejected_count = int(rejected.sum())
    accepted = total - rejected_count

    score = (
        round(accepted / total * 100, 2)
        if total > 0 else None
    )

    result.update({
        "total_records": total,
        "accepted_records": accepted,
        "rejected_records": rejected_count,
        "duplicate_records": int(duplicates.sum()),
        "null_keys": int(null_keys.sum()),
        "invalid_financial_records": int(
            invalid_financial.sum()
        ),
        "quality_score": score,
        "status": (
            "NO_NEW_DATA" if total == 0
            else "PASSED" if rejected_count == 0
            else "FAILED"
        )
    })

    return result


def generate_scorecard():

    OUTPUT.mkdir(parents=True, exist_ok=True)

    results = []

    for path in sorted(REPORTS.glob("batch_*.json")):

        with path.open("r", encoding="utf-8") as file:
            batch = json.load(file)

        for report in batch["datasets"]:
            results.append(evaluate_dataset(report))

    if not results:
        raise ValueError("No ingestion reports found")

    scorecard = pd.DataFrame(results)

    scorecard.to_csv(
        OUTPUT / "dataset_quality_scorecard.csv",
        index=False
    )

    batch_summary = scorecard.groupby(
        "batch_id", as_index=False
    ).agg(
        total_records=("total_records", "sum"),
        accepted_records=("accepted_records", "sum"),
        rejected_records=("rejected_records", "sum"),
        duplicate_records=("duplicate_records", "sum"),
        null_keys=("null_keys", "sum"),
        invalid_financial_records=(
            "invalid_financial_records", "sum"
        )
    )

    batch_summary["quality_score"] = (
        batch_summary["accepted_records"]
        / batch_summary["total_records"].replace(0, float("nan"))
        * 100
    ).round(2)

    batch_status = scorecard.groupby("batch_id")[
        "status"
    ].apply(
        lambda statuses: (
            "FAILED" if "FAILED" in statuses.values
            else "NO_NEW_DATA"
            if (statuses == "NO_NEW_DATA").all()
            else "PASSED"
        )
    )

    batch_summary["status"] = (
        batch_summary["batch_id"].map(batch_status)
    )

    batch_summary.to_csv(
        OUTPUT / "batch_quality_scorecard.csv",
        index=False
    )

    print("\nCAREBRIDGE DATA QUALITY SCORECARD")
    print("-" * 65)

    print(scorecard[[
        "dataset",
        "total_records",
        "accepted_records",
        "rejected_records",
        "quality_score",
        "status"
    ]].to_string(index=False))

    print("-" * 65)
    print(f"Dataset checks: {len(scorecard)}")
    print(f"Reports saved to: {OUTPUT}")

    return scorecard


if __name__ == "__main__":
    generate_scorecard()
