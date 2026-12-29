"""Unit tests for Streamlit dashboard live MySQL data-access helpers."""

from decimal import Decimal
from unittest.mock import MagicMock

import pandas as pd
import pytest
from sqlalchemy.exc import OperationalError

from dashboard import data_access
from src.database.loader import ANALYTICS_VIEWS


def test_fetch_view_rejects_unknown_view():
    with pytest.raises(ValueError, match="Unsupported analytics view"):
        data_access.fetch_view("patients")


def test_fetch_view_raises_clear_error_on_db_failure():
    mock_engine = MagicMock()
    mock_engine.connect.side_effect = OperationalError("SELECT 1", {}, Exception("connection refused"))

    with pytest.raises(data_access.DashboardDataError, match="Unable to load analytics view"):
        data_access.fetch_view("clinic_performance", engine=mock_engine)


def test_compute_executive_kpis_from_live_dataframes():
    views = {name: pd.DataFrame() for name in ANALYTICS_VIEWS}
    views["analytics_patient_view"] = pd.DataFrame({"patient_id": ["P1", "P2"]})
    views["clinic_performance"] = pd.DataFrame({
        "clinic_id": ["C1", "C2"],
        "total_appointments": [10, 5],
        "total_visits": [8, 4],
    })
    views["monthly_revenue"] = pd.DataFrame({
        "revenue_month": ["2026-01", "2026-02"],
        "net_revenue": [Decimal("1000.50"), Decimal("499.50")],
    })
    views["payment_collection_summary"] = pd.DataFrame({
        "amount_paid": [Decimal("1200.00")],
        "outstanding_amount": [Decimal("300.00")],
    })

    kpis = data_access.compute_executive_kpis(views)
    assert kpis["total_patients"] == 2
    assert kpis["total_clinics"] == 2
    assert kpis["total_appointments"] == 15
    assert kpis["total_visits"] == 12
    assert kpis["net_revenue"] == Decimal("1500.00")
    assert kpis["amount_paid"] == Decimal("1200.00")
    assert kpis["outstanding_amount"] == Decimal("300.00")
