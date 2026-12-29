
import json
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "reports/reconciliation"


def analyze_billing_impact():

    original = pd.read_csv(
        ROOT / "data/source/billing.csv"
    )

    corrections = pd.read_csv(
        ROOT / "data/incremental/billing.csv"
    )

    if corrections["bill_id"].duplicated().any():
        raise ValueError("Duplicate billing corrections")

    comparison = original.merge(
        corrections,
        on="bill_id",
        suffixes=("_before", "_after"),
        validate="one_to_one"
    )

    if len(comparison) != len(corrections):
        raise ValueError("Unmatched billing corrections")

    comparison["revenue_difference"] = (
        comparison["net_amount_after"]
        - comparison["net_amount_before"]
    ).round(2)

    comparison["discount_difference"] = (
        comparison["discount_amount_after"]
        - comparison["discount_amount_before"]
    ).round(2)

    updated = original.set_index("bill_id")
    updated.update(corrections.set_index("bill_id"))
    updated = updated.reset_index()

    original_revenue = round(
        float(original["net_amount"].sum()), 2
    )

    corrected_revenue = round(
        float(updated["net_amount"].sum()), 2
    )

    expected_difference = round(
        float(comparison["revenue_difference"].sum()), 2
    )

    actual_difference = round(
        corrected_revenue - original_revenue, 2
    )

    duplicate_count = int(
        updated["bill_id"].duplicated().sum()
    )

    passed = (
        len(original) == len(updated)
        and duplicate_count == 0
        and expected_difference == actual_difference
    )

    summary = {
        "original_bill_count": len(original),
        "corrected_records": len(comparison),
        "final_bill_count": len(updated),
        "duplicate_records": duplicate_count,
        "original_revenue": original_revenue,
        "corrected_revenue": corrected_revenue,
        "expected_revenue_difference": expected_difference,
        "actual_revenue_difference": actual_difference,
        "status": "PASSED" if passed else "FAILED"
    }

    OUTPUT.mkdir(parents=True, exist_ok=True)

    comparison[[
        "bill_id",
        "gross_amount_before",
        "gross_amount_after",
        "discount_amount_before",
        "discount_amount_after",
        "net_amount_before",
        "net_amount_after",
        "revenue_difference",
        "discount_difference"
    ]].to_csv(
        OUTPUT / "billing_correction_impact.csv",
        index=False
    )

    with (OUTPUT / "billing_impact_summary.json").open(
        "w", encoding="utf-8"
    ) as file:
        json.dump(summary, file, indent=4)

    print("\nCAREBRIDGE BILLING IMPACT ANALYSIS")
    print("-" * 50)

    for key, value in summary.items():
        print(f"{key}: {value}")

    return summary


if __name__ == "__main__":
    result = analyze_billing_impact()

    if result["status"] != "PASSED":
        raise SystemExit(1)
