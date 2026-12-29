import csv
import json

import pytest

from src.cdc_quality_recovery.quality import (
    SCHEMAS,
    validate_batch,
)


@pytest.fixture
def records():
    return {
        "patients": [
            ["P1", "Synthetic Patient", "1990-01-01",
             "Bengaluru", "2025-01-01", "HMS",
             "2026-01-01 10:00:00"]
        ],
        "clinics": [
            ["C1", "Test Clinic", "Bengaluru", "South", "1"]
        ],
        "appointments": [
            ["A1", "P1", "C1", "2026-01-02 10:00:00",
             "COMPLETED", "APP", "2026-01-02 11:00:00"]
        ],
        "visits": [
            ["V1", "A1", "P1", "C1",
             "2026-01-02 10:30:00",
             "CONSULTATION", "COMPLETED"]
        ],
        "billing": [
            ["B1", "V1", "2026-01-02",
             "1000", "100", "900", "ISSUED",
             "2026-01-02 12:00:00"]
        ],
        "payments": [
            ["PY1", "B1", "2026-01-02 13:00:00",
             "900", "SUCCESS", "REF1"]
        ],
    }


@pytest.fixture
def policy():
    return {
        "patients": {"source_system": ["HMS"]},
        "clinics": {"active_flag": ["0", "1"]},
        "appointments": {
            "appointment_status": ["COMPLETED"],
            "booking_channel": ["APP"]
        },
        "visits": {
            "visit_type": ["CONSULTATION"],
            "visit_status": ["COMPLETED"]
        },
        "billing": {"bill_status": ["ISSUED"]},
        "payments": {"payment_status": ["SUCCESS"]}
    }


def write_source(path, records):
    path.mkdir(exist_ok=True)

    for dataset, rows in records.items():
        with (path / f"{dataset}.csv").open(
            "w", newline=""
        ) as file:
            writer = csv.writer(file)
            writer.writerow(SCHEMAS[dataset])
            writer.writerows(rows)


def run_batch(tmp_path, records, policy):
    source = tmp_path / "source"
    output = tmp_path / "output"

    write_source(source, records)

    summary = validate_batch(
        source, output, policy, "TEST_BATCH"
    )

    rejects = [
        json.loads(line)
        for line in (output / "quarantine.jsonl")
        .read_text().splitlines()
    ]

    return summary, rejects


def test_valid_baseline(tmp_path, records, policy):
    summary, rejects = run_batch(
        tmp_path, records, policy
    )

    assert summary["gold_allowed"]
    assert not rejects
    assert sum(
        card["accepted"] for card in summary["datasets"]
    ) == 6


@pytest.mark.parametrize(
    "dataset,field,value,reason",
    [
        ("patients", "patient_id", "",
         "MISSING_REQUIRED:patient_id"),

        ("patients", "date_of_birth", "2030-01-01",
         "INVALID_PATIENT_DATE_ORDER"),

        ("patients", "date_of_birth", "invalid",
         "INVALID_DATE:date_of_birth"),

        ("appointments", "clinic_id", "UNKNOWN",
         "INVALID_FOREIGN_KEY:clinic_id"),

        ("appointments", "patient_id", "UNKNOWN",
         "INVALID_FOREIGN_KEY:patient_id"),

        ("appointments", "appointment_status", "UNKNOWN",
         "INVALID_CATEGORY:appointment_status"),

        ("visits", "visit_datetime", "invalid",
         "INVALID_TIMESTAMP:visit_datetime"),

        ("visits", "appointment_id", "UNKNOWN",
         "INVALID_FOREIGN_KEY:appointment_id"),

        ("billing", "gross_amount", "-100",
         "INVALID_AMOUNT:gross_amount"),

        ("billing", "discount_amount", "2000",
         "DISCOUNT_EXCEEDS_GROSS"),

        ("billing", "net_amount", "500",
         "NET_AMOUNT_MISMATCH"),

        ("billing", "gross_amount", "NaN",
         "INVALID_AMOUNT:gross_amount"),

        ("payments", "payment_amount", "-1",
         "INVALID_AMOUNT:payment_amount"),

        ("payments", "bill_id", "UNKNOWN",
         "INVALID_FOREIGN_KEY:bill_id"),

        ("clinics", "active_flag", "7",
         "INVALID_CATEGORY:active_flag"),
    ]
)
def test_critical_rules(
    tmp_path, records, policy,
    dataset, field, value, reason
):
    index = SCHEMAS[dataset].index(field)
    records[dataset][0][index] = value

    summary, rejects = run_batch(
        tmp_path, records, policy
    )

    assert not summary["gold_allowed"]

    assert any(
        reason in item["reasons"]
        and item["severity"] == "CRITICAL"
        for item in rejects
    )


def test_duplicate_delivery(tmp_path, records, policy):
    records["patients"].append(
        records["patients"][0].copy()
    )

    summary, rejects = run_batch(
        tmp_path, records, policy
    )

    assert summary["gold_allowed"]
    assert len(rejects) == 1
    assert rejects[0]["reasons"] == ["DUPLICATE_KEY"]
    assert rejects[0]["severity"] == "WARNING"


def test_latest_update_wins(tmp_path, records, policy):
    updated = records["patients"][0].copy()
    updated[3] = "Pune"
    updated[6] = "2026-02-01 10:00:00"

    records["patients"].append(updated)

    summary, _ = run_batch(
        tmp_path, records, policy
    )

    assert summary["gold_allowed"]

    output = tmp_path / "output/patients_validated.csv"

    with output.open() as file:
        rows = list(csv.DictReader(file))

    assert len(rows) == 1
    assert rows[0]["city"] == "Pune"


def test_conflicting_duplicates(tmp_path, records, policy):
    conflicting = records["patients"][0].copy()
    conflicting[3] = "Pune"

    records["patients"].append(conflicting)

    summary, rejects = run_batch(
        tmp_path, records, policy
    )

    assert not summary["gold_allowed"]

    assert any(
        "CONFLICTING_DUPLICATE_KEY" in item["reasons"]
        for item in rejects
    )


def test_schema_drift(tmp_path, records, policy):
    source = tmp_path / "source"
    write_source(source, records)

    patient_file = source / "patients.csv"

    patient_file.write_text(
        patient_file.read_text().replace(
            "patient_id", "patient_identifier", 1
        )
    )

    summary = validate_batch(
        source, tmp_path / "output",
        policy, "SCHEMA_TEST"
    )

    patient_card = summary["datasets"][0]

    assert not summary["gold_allowed"]
    assert "patient_id" in patient_card["schema_missing"]


def test_corrected_rerun(tmp_path, records, policy):
    records["billing"][0][6] = "BAD_STATUS"

    failed, _ = run_batch(
        tmp_path, records, policy
    )

    assert not failed["gold_allowed"]

    records["billing"][0][6] = "ISSUED"

    corrected, rejects = run_batch(
        tmp_path, records, policy
    )

    assert corrected["gold_allowed"]
    assert not rejects

    assert sum(
        card["accepted"] for card in corrected["datasets"]
    ) == 6


def test_count_reconciliation(tmp_path, records, policy):
    records["patients"].append(
        records["patients"][0].copy()
    )

    summary, _ = run_batch(
        tmp_path, records, policy
    )

    for card in summary["datasets"]:
        assert (
            card["total"]
            == card["accepted"] + card["rejected"]
        )
