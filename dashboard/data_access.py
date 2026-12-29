"""Shared MySQL data-access layer for the CareBridge Streamlit dashboard.

Queries only the seven verified MySQL analytics views via SQLAlchemy.
Never returns hardcoded metrics or mock data on failure.
"""

from decimal import Decimal

import pandas as pd
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from src.database.loader import ANALYTICS_VIEWS, get_mysql_engine


class DashboardDataError(RuntimeError):
    """Raised when live dashboard analytics views cannot be queried."""


def fetch_view(view_name, engine=None):
    """Fetch one allowed MySQL analytics view as a pandas DataFrame."""
    if view_name not in ANALYTICS_VIEWS:
        raise ValueError(f"Unsupported analytics view: {view_name}")

    active_engine = engine
    try:
        if active_engine is None:
            active_engine = get_mysql_engine()
        with active_engine.connect() as conn:
            return pd.read_sql_query(text(f"SELECT * FROM `{view_name}`"), conn)
    except (SQLAlchemyError, ValueError, OSError) as error:
        raise DashboardDataError(
            f"Unable to load analytics view '{view_name}' from MySQL. "
            f"Verify MySQL is running and DB_*/MYSQL_* environment variables are configured. "
            f"Details: {error}"
        ) from error


def fetch_all_views(engine=None):
    """Load all seven analytics views into a dictionary of DataFrames."""
    active_engine = engine or get_mysql_engine()
    return {view: fetch_view(view, engine=active_engine) for view in ANALYTICS_VIEWS}


def compute_executive_kpis(views):
    """Derive executive KPI figures exclusively from live MySQL view DataFrames."""
    patients_df = views["analytics_patient_view"]
    clinics_df = views["clinic_performance"]
    revenue_df = views["monthly_revenue"]
    collection_df = views["payment_collection_summary"]

    total_patients = int(len(patients_df))
    total_clinics = int(clinics_df["clinic_id"].nunique()) if not clinics_df.empty else 0
    total_appointments = int(clinics_df["total_appointments"].sum()) if not clinics_df.empty else 0
    total_visits = int(clinics_df["total_visits"].sum()) if not clinics_df.empty else 0
    net_revenue = (
        sum((Decimal(str(v)) for v in revenue_df["net_revenue"]), Decimal("0.00"))
        if not revenue_df.empty else Decimal("0.00")
    )
    amount_paid = (
        sum((Decimal(str(v)) for v in collection_df["amount_paid"]), Decimal("0.00"))
        if not collection_df.empty else Decimal("0.00")
    )
    outstanding = (
        sum((Decimal(str(v)) for v in collection_df["outstanding_amount"]), Decimal("0.00"))
        if not collection_df.empty else Decimal("0.00")
    )
    billed = sum((Decimal(str(v)) for v in collection_df["net_amount"]), Decimal("0.00")) if not collection_df.empty and "net_amount" in collection_df else net_revenue

    return {
        "total_patients": total_patients,
        "total_clinics": total_clinics,
        "total_appointments": total_appointments,
        "total_visits": total_visits,
        "net_revenue": net_revenue,
        "amount_paid": amount_paid,
        "outstanding_amount": outstanding,
        "billed_revenue": billed,
        "collection_rate": (amount_paid / billed * 100) if billed else Decimal("0.00"),
    }
