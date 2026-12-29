"""Revenue and Payment Collection analytics page."""

import sys
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dashboard.data_access import DashboardDataError, fetch_view

st.set_page_config(page_title="Revenue & Collections | CareBridge", layout="wide")
st.title("Revenue & Payment Collection")
st.caption("Reads `monthly_revenue`, `clinic_revenue`, `payment_collection_summary`, and `payment_status_summary`.")

with st.spinner("Loading revenue and payment collection views..."):
    try:
        monthly_df = fetch_view("monthly_revenue")
        clinic_rev_df = fetch_view("clinic_revenue")
        collection_df = fetch_view("payment_collection_summary")
        pay_status_df = fetch_view("payment_status_summary")
    except DashboardDataError as error:
        st.error(str(error))
        st.stop()

if monthly_df.empty and clinic_rev_df.empty and collection_df.empty:
    st.warning("No revenue or payment data found in MySQL analytics views.")
    st.stop()

with st.sidebar:
    st.header("Filters")
    clinic_names = sorted(clinic_rev_df["clinic_name"].dropna().unique().tolist()) if not clinic_rev_df.empty else []
    selected_clinics = st.multiselect("Clinic", clinic_names, default=clinic_names)
    statuses = sorted(pay_status_df["payment_status"].dropna().unique().tolist()) if not pay_status_df.empty else []
    selected_statuses = st.multiselect("Payment Status", statuses, default=statuses)

filtered_collection = collection_df.copy()
if not filtered_collection.empty:
    filtered_collection["bill_date"] = pd.to_datetime(filtered_collection["bill_date"])
    min_date = filtered_collection["bill_date"].min()
    max_date = filtered_collection["bill_date"].max()
    if pd.notna(min_date) and pd.notna(max_date):
        date_range = st.sidebar.date_input(
            "Bill Date Range",
            value=(min_date.date(), max_date.date()),
        )
        if isinstance(date_range, tuple) and len(date_range) == 2:
            filtered_collection = filtered_collection[
                (filtered_collection["bill_date"].dt.date >= date_range[0])
                & (filtered_collection["bill_date"].dt.date <= date_range[1])
            ]

filtered_clinic_rev = clinic_rev_df.copy()
if not filtered_clinic_rev.empty and selected_clinics:
    filtered_clinic_rev = filtered_clinic_rev[filtered_clinic_rev["clinic_name"].isin(selected_clinics)]

filtered_pay_status = pay_status_df.copy()
if not filtered_pay_status.empty and selected_statuses:
    filtered_pay_status = filtered_pay_status[filtered_pay_status["payment_status"].isin(selected_statuses)]

if not filtered_collection.empty:
    c1, c2, c3 = st.columns(3)
    c1.metric("Filtered Billed (Net)", f"{filtered_collection['net_amount'].sum():,.2f}")
    c2.metric("Filtered Collected", f"{filtered_collection['amount_paid'].sum():,.2f}")
    c3.metric("Filtered Outstanding", f"{filtered_collection['outstanding_amount'].sum():,.2f}")

st.subheader("Monthly Gross, Discount & Net Revenue")
if monthly_df.empty:
    st.info("No monthly revenue records available.")
else:
    st.line_chart(monthly_df.set_index("revenue_month")[["gross_revenue", "total_discount", "net_revenue"]])

left, right = st.columns(2)
with left:
    st.subheader("Clinic Revenue Comparison")
    if filtered_clinic_rev.empty:
        st.info("No clinics match the selected filters.")
    else:
        st.bar_chart(filtered_clinic_rev.set_index("clinic_name")["total_net_revenue"])
with right:
    st.subheader("Payments by Status")
    if filtered_pay_status.empty:
        st.info("No payment statuses match the selected filters.")
    else:
        st.bar_chart(filtered_pay_status.set_index("payment_status")["total_payment_amount"])

st.divider()
st.subheader("Bill-Level Payment Collection Sample")
if filtered_collection.empty:
    st.info("No billing records match the selected date range.")
else:
    st.dataframe(filtered_collection.head(500), use_container_width=True, hide_index=True)
