import argparse
import csv
import json
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

SCHEMAS = {
    "patients": "patient_id full_name date_of_birth city registration_date source_system updated_at",
    "clinics": "clinic_id clinic_name city region active_flag",
    "appointments": "appointment_id patient_id clinic_id appointment_datetime appointment_status booking_channel updated_at",
    "visits": "visit_id appointment_id patient_id clinic_id visit_datetime visit_type visit_status",
    "billing": "bill_id visit_id bill_date gross_amount discount_amount net_amount bill_status updated_at",
    "payments": "payment_id bill_id payment_datetime payment_amount payment_status payment_reference",
}

SCHEMAS = {k: v.split() for k, v in SCHEMAS.items()}

REFERENCES = {
    "appointments": {
        "patient_id": "patients",
        "clinic_id": "clinics"
    },
    "visits": {
        "patient_id": "patients",
        "clinic_id": "clinics",
        "appointment_id": "appointments"
    },
    "billing": {"visit_id": "visits"},
    "payments": {"bill_id": "billing"},
}

DATE_FIELDS = {
    "date_of_birth", "registration_date", "bill_date"
}

TIME_FIELDS = {
    "updated_at", "appointment_datetime",
    "visit_datetime", "payment_datetime"
}

MONEY_FIELDS = {
    "gross_amount", "discount_amount",
    "net_amount", "payment_amount"
}


def valid_date(value, timestamp=False):
    try:
        parsed = (
            datetime.fromisoformat(value)
            if timestamp else date.fromisoformat(value)
        )
        return 1900 <= parsed.year <= 2100
    except (ValueError, TypeError):
        return False


def validate_row(dataset, row, policy, accepted_keys):
    reasons = []

    for field in SCHEMAS[dataset]:
        value = row.get(field, "")

        if not value:
            reasons.append(f"MISSING_REQUIRED:{field}")
            continue

        if field in DATE_FIELDS and not valid_date(value):
            reasons.append(f"INVALID_DATE:{field}")

        if field in TIME_FIELDS and not valid_date(value, True):
            reasons.append(f"INVALID_TIMESTAMP:{field}")

        if field in MONEY_FIELDS:
            try:
                amount = Decimal(value)
                if not amount.is_finite() or amount < 0:
                    reasons.append(f"INVALID_AMOUNT:{field}")
            except InvalidOperation:
                reasons.append(f"INVALID_AMOUNT:{field}")

        allowed = policy.get(dataset, {}).get(field)
        if allowed is not None and value not in allowed:
            reasons.append(f"INVALID_CATEGORY:{field}")

    for field, parent in REFERENCES.get(dataset, {}).items():
        if row.get(field) not in accepted_keys.get(parent, set()):
            reasons.append(f"INVALID_FOREIGN_KEY:{field}")

    if dataset == "billing" and not any(
        "AMOUNT" in reason or "MISSING_REQUIRED" in reason
        for reason in reasons
    ):
        gross = Decimal(row["gross_amount"])
        discount = Decimal(row["discount_amount"])
        net = Decimal(row["net_amount"])

        if discount > gross:
            reasons.append("DISCOUNT_EXCEEDS_GROSS")

        if abs(gross - discount - net) > Decimal("0.01"):
            reasons.append("NET_AMOUNT_MISMATCH")

    if dataset == "patients":
        if (
            valid_date(row.get("date_of_birth", ""))
            and valid_date(row.get("registration_date", ""))
            and row["date_of_birth"] > row["registration_date"]
        ):
            reasons.append("INVALID_PATIENT_DATE_ORDER")

    return reasons


def validate_batch(source, output, policy, batch_id, seed_accepted_keys=None):
    source = Path(source)
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)

    accepted_keys = {
        dataset: set(keys)
        for dataset, keys in (seed_accepted_keys or {}).items()
    }
    scorecards = []
    quarantine = []

    for dataset, fields in SCHEMAS.items():
        path = source / f"{dataset}.csv"
        pk = fields[0]

        with path.open(newline="") as file:
            reader = csv.DictReader(file)
            missing = set(fields) - set(reader.fieldnames or [])
            extra = set(reader.fieldnames or []) - set(fields)
            raw_rows = list(reader)

        groups = defaultdict(list)
        accepted = []
        dataset_rejects = []

        def reject(row, reasons, severity="CRITICAL"):
            dataset_rejects.append({
                "dataset": dataset,
                "record_key": row.get(pk),
                "batch_id": batch_id,
                "source_file": str(path),
                "severity": severity,
                "reasons": reasons,
                "record": row,
            })

        if missing:
            for row in raw_rows:
                reject(row, ["SCHEMA_MISSING:" + ",".join(sorted(missing))])
        else:
            for raw in raw_rows:
                row = {
                    field: (raw.get(field) or "").strip()
                    for field in fields
                }

                for field in policy.get(dataset, {}):
                    row[field] = row[field].upper()

                reasons = validate_row(
                    dataset, row, policy, accepted_keys
                )

                if None in raw:
                    reasons.append("MALFORMED_CSV_ROW")

                if reasons:
                    reject(row, reasons)
                else:
                    groups[row[pk]].append(row)

            for key, rows in groups.items():
                rows.sort(key=lambda row: (
                    row.get("updated_at", ""),
                    json.dumps(row, sort_keys=True)
                ))

                winner = rows[-1]
                latest = winner.get("updated_at", "")

                conflicting = any(
                    row.get("updated_at", "") == latest
                    and row != winner
                    for row in rows[:-1]
                )

                if conflicting:
                    for row in rows:
                        reject(row, ["CONFLICTING_DUPLICATE_KEY"])
                    continue

                accepted.append(winner)

                for row in rows[:-1]:
                    reject(row, ["DUPLICATE_KEY"], "WARNING")

        accepted_keys[dataset] = accepted_keys.get(dataset, set()) | {
            row[pk] for row in accepted
        }

        with (output / f"{dataset}_validated.csv").open(
            "w", newline=""
        ) as file:
            writer = csv.DictWriter(file, fieldnames=fields)
            writer.writeheader()
            writer.writerows(accepted)

        quarantine.extend(dataset_rejects)

        duplicate_count = sum(
            any("DUPLICATE_KEY" in reason for reason in item["reasons"])
            for item in dataset_rejects
        )

        critical_count = sum(
            item["severity"] == "CRITICAL"
            for item in dataset_rejects
        )

        card = {
            "dataset": dataset,
            "batch_id": batch_id,
            "total": len(raw_rows),
            "accepted": len(accepted),
            "rejected": len(dataset_rejects),
            "duplicates": duplicate_count,
            "late_arriving": 0,
            "critical": critical_count,
            "schema_missing": sorted(missing),
            "schema_extra_ignored": sorted(extra),
            "quality_gate": (
                "BLOCK" if critical_count or missing else "PASS"
            )
        }

        assert card["total"] == card["accepted"] + card["rejected"]

        scorecards.append(card)

        print(
            f"{dataset}: total={card['total']} "
            f"accepted={card['accepted']} "
            f"rejected={card['rejected']} "
            f"gate={card['quality_gate']}"
        )

    with (output / "quarantine.jsonl").open("w") as file:
        for item in quarantine:
            file.write(json.dumps(item) + "\n")

    summary = {
        "batch_id": batch_id,
        "gold_allowed": all(
            card["quality_gate"] == "PASS" for card in scorecards
        ),
        "datasets": scorecards
    }

    (output / "quality_summary.json").write_text(
        json.dumps(summary, indent=2) + "\n"
    )

    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument(
        "--policy", default="config/cdc_quality_policy.json"
    )
    args = parser.parse_args()

    policy = json.loads(Path(args.policy).read_text())

    summary = validate_batch(
        args.source, args.output, policy, args.batch_id
    )

    print("GOLD PUBLICATION ALLOWED:", summary["gold_allowed"])
