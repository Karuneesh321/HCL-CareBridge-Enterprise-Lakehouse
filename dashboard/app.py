"""CareBridge Analytics executive overview."""
import sys
from pathlib import Path
import pandas as pd
import streamlit as st
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path: sys.path.insert(0, str(ROOT))
from dashboard.data_access import DashboardDataError, compute_executive_kpis, fetch_all_views
from dashboard.ui import apply_theme, hero, kpi_row, empty, csv_download

st.set_page_config(page_title="CareBridge Analytics", page_icon="🏥", layout="wide", initial_sidebar_state="expanded")
apply_theme(); hero("CareBridge Analytics", "Enterprise Healthcare Intelligence Platform")
@st.cache_data(ttl=60, show_spinner=False)
def load(): return fetch_all_views()
with st.spinner("Connecting to live MySQL analytics views..."):
    try: views = load()
    except DashboardDataError as error:
        st.error(str(error)); st.info("Configure DB_HOST/DB_USER/DB_PASSWORD/DB_NAME (or MYSQL_* equivalents), then reload."); st.stop()
k = compute_executive_kpis(views)
if all(v == 0 for v in (k["total_patients"], k["total_appointments"], k["total_visits"])):
    st.warning("Connected to MySQL, but the analytics views currently contain no records."); st.stop()
kpi_row([("Total Patients", f"{k['total_patients']:,}"), ("Appointments", f"{k['total_appointments']:,}"), ("Completed Visits", f"{k['total_visits']:,}"), ("Billed Revenue", f"${k['billed_revenue']:,.2f}"), ("Payments Collected", f"${k['amount_paid']:,.2f}"), ("Collection Rate", f"{k['collection_rate']:.1f}%")])
st.divider(); left, right = st.columns(2)
with left:
    st.subheader("Patient registration trend"); p = views["analytics_patient_view"].copy()
    if p.empty: empty("No registration data available.")
    else:
        p["registration_date"] = pd.to_datetime(p["registration_date"]); st.line_chart(p.groupby(p["registration_date"].dt.to_period("M").astype(str)).size().rename("registrations"))
with right:
    st.subheader("Appointment status distribution"); a = views["appointment_summary"]
    if a.empty: empty("No appointment status data available.")
    else: st.bar_chart(a.groupby("appointment_status")["total_appointments"].sum())
left, right = st.columns(2)
with left:
    st.subheader("Monthly revenue trend"); m = views["monthly_revenue"]
    if m.empty: empty("No revenue data available.")
    else: st.line_chart(m.set_index("revenue_month")[["gross_revenue", "net_revenue"]])
with right:
    st.subheader("Payment status breakdown"); ps = views["payment_status_summary"]
    if ps.empty: empty("No payment status data available.")
    else: st.bar_chart(ps.set_index("payment_status")["total_payment_amount"])
st.subheader("Top performing clinics"); cr = views["clinic_revenue"]
if cr.empty: empty("No clinic revenue data available.")
else: st.bar_chart(cr.sort_values("total_net_revenue", ascending=False).head(10).set_index("clinic_name")["total_net_revenue"])
csv_download(cr, "Download clinic revenue CSV", "carebridge_clinic_revenue.csv", "home-clinic-csv")
