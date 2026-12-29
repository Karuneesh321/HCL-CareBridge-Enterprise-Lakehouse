"""CareBridge Enterprise Lakehouse — Executive KPI Dashboard."""

import sys
from pathlib import Path

import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dashboard.data_access import DashboardDataError, compute_executive_kpis, fetch_all_views

st.set_page_config(
    page_title="CareBridge Healthcare Analytics",
    layout="wide",
)

st.title("CareBridge – Enterprise Healthcare Analytics")
st.caption("Live analytics backed by MySQL Gold views (privacy-safe patient reporting).")


@st.cache_data(ttl=60, show_spinner=False)
def _load_views():
    return fetch_all_views()


with st.spinner("Loading live analytics views from MySQL..."):
    try:
        views = _load_views()
    except DashboardDataError as error:
        st.error(str(error))
        st.info(
            "Configure `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD` "
            "(or `MYSQL_*` equivalents) in `.env`, load approved Gold data with "
            "`python -m src.database.loader`, and reload this page."
        )
        st.stop()

kpis = compute_executive_kpis(views)

if all(v == 0 for v in (kpis["total_patients"], kpis["total_clinics"], kpis["total_appointments"])):
    st.warning("Connected to MySQL, but analytics views currently contain no records.")
    st.stop()

col1, col2, col3, col4 = st.columns(4)
col1.metric("Active Patients", f"{kpis['total_patients']:,}")
col2.metric("Clinics", f"{kpis['total_clinics']:,}")
col3.metric("Appointments", f"{kpis['total_appointments']:,}")
col4.metric("Visits", f"{kpis['total_visits']:,}")

col5, col6, col7 = st.columns(3)
col5.metric("Net Revenue", f"{kpis['net_revenue']:,.2f}")
col6.metric("Amount Collected", f"{kpis['amount_paid']:,.2f}")
col7.metric("Outstanding Balance", f"{kpis['outstanding_amount']:,.2f}")

st.divider()

left, right = st.columns(2)
with left:
    st.subheader("Monthly Net Revenue")
    monthly = views["monthly_revenue"]
    if monthly.empty:
        st.info("No monthly revenue data available.")
    else:
        st.bar_chart(monthly.set_index("revenue_month")["net_revenue"])

with right:
    st.subheader("Top Clinics by Net Revenue")
    clinic_rev = views["clinic_revenue"]
    if clinic_rev.empty:
        st.info("No clinic revenue data available.")
    else:
        top_clinics = clinic_rev.sort_values("total_net_revenue", ascending=False).head(10)
        st.bar_chart(top_clinics.set_index("clinic_name")["total_net_revenue"])

st.caption("Use the sidebar to explore Patients & Clinics, Appointments & Visits, and Revenue & Collections.")
