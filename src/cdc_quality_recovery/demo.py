import argparse
import csv
import json

from collections import defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from pyspark.sql import functions as F

from .spark_session import create_spark
from .cdc import initialize_snapshot, current_view
from .recovery import run_cdc_batch


def read_rows(path):
    with path.open(newline="") as file:
        return list(csv.DictReader(file))


def total_revenue(dataframe):
    return dataframe.agg(
        F.sum(
            F.col("net_amount").cast("decimal(18,2)")
        ).alias("revenue")
    ).first()["revenue"]


def main(source, output, report_path):
    source = Path(source)
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)

    patients = read_rows(source / "patients.csv")
    bills = read_rows(source / "billing.csv")
    payments = read_rows(source / "payments.csv")
    visits = read_rows(source / "visits.csv")

    successful_payments = defaultdict(Decimal)

    for payment in payments:
        if payment["payment_status"] == "SUCCESS":
            successful_payments[payment["bill_id"]] += Decimal(
                payment["payment_amount"]
            )

    patient = patients[0]

    bill = next(
        (
            row for row in bills
            if Decimal(row["net_amount"]) > 0
            and Decimal(row["net_amount"])
            == successful_payments[row["bill_id"]]
        ),
        bills[0]
    )

    adjustment = Decimal("100.00")

    previous_net = Decimal(bill["net_amount"])
    corrected_net = previous_net + adjustment
    previous_paid = successful_payments[bill["bill_id"]]

    new_city = (
        "Pune" if patient["city"] != "Pune"
        else "Bengaluru"
    )

    events = [
        {
            "entity": "patients",
            "business_key": patient["patient_id"],
            "operation": "UPDATE",
            "source_sequence": 1,
            "event_timestamp": (
                datetime.fromisoformat(patient["updated_at"])
                + timedelta(days=1)
            ).isoformat(),
            "payload": {"city": new_city}
        },
        {
            "entity": "billing",
            "business_key": bill["bill_id"],
            "operation": "UPDATE",
            "source_sequence": 1,
            "event_timestamp": (
                datetime.fromisoformat(bill["updated_at"])
                + timedelta(days=1)
            ).isoformat(),
            "payload": {
                "gross_amount": str(
                    Decimal(bill["gross_amount"]) + adjustment
                ),
                "net_amount": str(corrected_net)
            }
        }
    ]

    event_file = output / "cdc_changes.json"
    event_file.write_text(json.dumps(events, indent=2))

    policy = json.loads(
        Path("config/cdc_quality_policy.json").read_text()
    )

    spark = create_spark()

    try:
        targets = {
            "patients": str(output / "patients_delta"),
            "billing": str(output / "billing_delta")
        }

        for entity, target in targets.items():
            initialize_snapshot(
                spark, entity,
                str(source / f"{entity}.csv"),
                target
            )

            print(f"[PASS] {entity} Delta snapshot")

        before = total_revenue(
            current_view(spark, targets["billing"])
        )

        manifest = run_cdc_batch(
            spark,
            json.loads(event_file.read_text()),
            targets,
            policy,
            {"visits": {row["visit_id"] for row in visits}},
            "SCALE_CDC_001",
            output / "checkpoints"
        )

        assert manifest["status"] == "SUCCESS", manifest

        current_patients = current_view(
            spark, targets["patients"]
        )

        current_bills = current_view(
            spark, targets["billing"]
        )

        after = total_revenue(current_bills)

        assert current_patients.count() == len(patients)
        assert current_bills.count() == len(bills)
        assert after - before == adjustment

        history = spark.read.format("delta").load(
            targets["patients"]
        )

        assert history.count() == len(patients) + 1

        summary = {
            "patient_records": len(patients),
            "billing_records": len(bills),
            "patient_history_records": history.count(),
            "cdc_events_applied": manifest["applied"],
            "patient_count_preserved": True,
            "billing_count_preserved": True,
            "previous_total_revenue": str(before),
            "corrected_total_revenue": str(after),
            "revenue_adjustment": str(after - before),
            "corrected_bill": {
                "bill_id": bill["bill_id"],
                "previous_net": str(previous_net),
                "corrected_net": str(corrected_net),
                "successful_payments": str(previous_paid),
                "outstanding_before": str(max(
                    Decimal("0"), previous_net - previous_paid
                )),
                "outstanding_after": str(max(
                    Decimal("0"), corrected_net - previous_paid
                ))
            },
            "result": "PASS"
        }

        report_path = Path(report_path)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps(summary, indent=2) + "\n"
        )

        print(json.dumps(summary, indent=2))
        print("SOURCE-SCALE CDC VALIDATION PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--report", required=True)
    args = parser.parse_args()

    main(args.source, args.output, args.report)
