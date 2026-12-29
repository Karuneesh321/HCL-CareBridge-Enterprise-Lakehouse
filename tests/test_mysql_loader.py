"""Mocked unit tests for Gold-to-MySQL loader (no live MySQL server required)."""

from decimal import Decimal
from datetime import date, datetime
from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.database import loader


def test_load_refuses_unapproved_gold_manifest(tmp_path):
    with pytest.raises(ValueError, match="unapproved Gold manifest"):
        loader.load_gold_to_mysql(
            {"batch_id": "B1", "status": "BLOCKED", "publish_allowed": False},
            gold_delta_root=tmp_path,
        )


def test_prepare_patients_redacts_missing_pii_columns():
    df = pd.DataFrame([{
        "patient_id": "PT00001",
        "city": "Pune",
        "registration_date": date(2025, 1, 1),
        "source_system": "HMS",
        "updated_at": pd.Timestamp("2026-01-01 10:00:00"),
    }])

    rows = loader.prepare_table_records("patients", df)

    assert len(rows) == 1
    assert rows[0]["full_name"] == "REDACTED_PT00001"
    assert rows[0]["date_of_birth"] is None
    assert isinstance(rows[0]["updated_at"], datetime)


def test_load_order_and_mocked_mysql_verification(tmp_path, monkeypatch):
    order = loader.LOAD_ORDER

    assert order.index("clinics") < order.index("appointments")
    assert order.index("patients") < order.index("appointments")
    assert order.index("appointments") < order.index("visits")
    assert order.index("visits") < order.index("billing")
    assert order.index("billing") < order.index("payments")

    fake_dfs = {
        "clinics": pd.DataFrame([{
            "clinic_id": "C1", "clinic_name": "C",
            "city": "BLR", "region": "S", "active_flag": 1
        }]),
        "patients": pd.DataFrame([{
            "patient_id": "P1", "city": "BLR",
            "registration_date": date(2025, 1, 1),
            "source_system": "HMS",
            "updated_at": datetime(2026, 1, 1, 10, 0, 0)
        }]),
        "appointments": pd.DataFrame([{
            "appointment_id": "A1", "patient_id": "P1",
            "clinic_id": "C1",
            "appointment_datetime": datetime(2026, 1, 2, 10, 0, 0),
            "appointment_status": "COMPLETED",
            "booking_channel": "APP",
            "updated_at": datetime(2026, 1, 2, 11, 0, 0)
        }]),
        "visits": pd.DataFrame([{
            "visit_id": "V1", "appointment_id": "A1",
            "patient_id": "P1", "clinic_id": "C1",
            "visit_datetime": datetime(2026, 1, 2, 10, 30, 0),
            "visit_type": "CONSULTATION", "visit_status": "COMPLETED"
        }]),
        "billing": pd.DataFrame([{
            "bill_id": "B1", "visit_id": "V1",
            "bill_date": date(2026, 1, 2),
            "gross_amount": Decimal("100.00"),
            "discount_amount": Decimal("10.00"),
            "net_amount": Decimal("90.00"),
            "bill_status": "ISSUED",
            "updated_at": datetime(2026, 1, 2, 12, 0, 0)
        }]),
        "payments": pd.DataFrame([{
            "payment_id": "PY1", "bill_id": "B1",
            "payment_datetime": datetime(2026, 1, 2, 13, 0, 0),
            "payment_amount": Decimal("90.00"),
            "payment_status": "SUCCESS",
            "payment_reference": "REF1"
        }]),
    }

    monkeypatch.setattr(
        loader, "_read_delta_as_dataframe",
        lambda path: fake_dfs[path.name]
    )

    mock_conn = MagicMock()

    def execute_side_effect(statement, params=None):
        result = MagicMock()
        sql = str(statement)

        if "COUNT(*)" in sql:
            result.scalar.return_value = 1

        elif sql.lstrip().upper().startswith("SELECT"):
            table = next(
                name for name in loader.LOAD_ORDER
                if f"FROM `{name}`" in sql
            )
            pk = loader.PRIMARY_KEYS[table]
            result.fetchall.return_value = [
                (fake_dfs[table].iloc[0][pk],)
            ]

        return result

    mock_conn.execute.side_effect = execute_side_effect

    mock_engine = MagicMock()
    mock_engine.begin.return_value.__enter__.return_value = mock_conn
    mock_engine.connect.return_value.__enter__.return_value = mock_conn

    manifest = {
        "batch_id": "B1",
        "status": "SUCCESS",
        "publish_allowed": True,
        "tables": [
            {"table": name, "row_count": 1}
            for name in loader.LOAD_ORDER
        ],
    }

    result = loader.load_gold_to_mysql(
        manifest,
        engine=mock_engine,
        gold_delta_root=tmp_path
    )

    assert result["status"] == "SUCCESS"
    assert set(result["tables"]) == set(loader.LOAD_ORDER)
    assert set(result["views"]) == set(loader.ANALYTICS_VIEWS)

    for table in loader.LOAD_ORDER:
        assert result["tables"][table]["verified_gold_keys"] == 1
        assert result["tables"][table]["status"] == "PASSED"

    assert all(
        view["status"] == "PASSED"
        for view in result["views"].values()
    )