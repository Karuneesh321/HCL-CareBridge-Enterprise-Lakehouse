"""Appointments and Visits analytics page."""

import sys
from pathlib import Path

import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dashboard.data_access import DashboardDataError, fetch_view

st.set_page_config(page_title="Appointments & Visits | CareBridge", layout="wide")
st.title("Appointments & Visits Analysis")
st.caption("Reads `appointment_summary` and `clinic_performance` from MySQL.")

with st.spinner("Loading appointment and visit data..."):
    try:
        appt_df = fetch_view("appointment_summary")
        clinics_df = fetch_view("clinic_performance")
    except DashboardDataError as error:
        st.error(str(error))
        st.stop()

if appt_df.empty and clinics_df.empty:
    st.warning("No appointment or visit records available in MySQL views.")
    st.stop()

with st.sidebar:
    st.header("Filters")
    statuses = sorted(appt_df["appointment_status"].dropna().unique().tolist()) if not appt_df.empty else []
    selected_statuses = st.multiselect("Appointment Status", statuses, default=statuses)
    channels = sorted(appt_df["booking_channel"].dropna().unique().tolist()) if not appt_df.empty else []
    selected_channels = st.multiselect("Booking Channel", channels, default=channels)
    clinic_names = sorted(clinics_df["clinic_name"].dropna().unique().tolist()) if not clinics_df.empty else []
    selected_clinics = st.multiselect("Clinic", clinic_names, default=clinic_names)

filtered_appt = appt_df.copy()
if not filtered_appt.empty:
    if selected_statuses:
        filtered_appt = filtered_appt[filtered_appt["appointment_status"].isin(selected_statuses)]
    if selected_channels:
        filtered_appt = filtered_appt[filtered_appt["booking_channel"].isin(selected_channels)]

filtered_clinics = clinics_df.copy()
if not filtered_clinics.empty and selected_clinics:
    filtered_clinics = filtered_clinics[filtered_clinics["clinic_name"].isin(selected_clinics)]

left, right = st.columns(2)
with left:
    st.subheader("Appointments by Status")
    if filtered_appt.empty:
        st.info("No appointments match the selected filters.")
    else:
        by_status = filtered_appt.groupby("appointment_status")["total_appointments"].sum()
        st.bar_chart(by_status)

with right:
    st.subheader("Appointments by Booking Channel")
    if filtered_appt.empty:
        st.info("No appointments match the selected filters.")
    else:
        by_channel = filtered_appt.groupby("booking_channel")["total_appointments"].sum()
        st.bar_chart(by_channel)

st.divider()
st.subheader("Clinic Appointment-to-Visit Conversion")
if filtered_clinics.empty:
    st.info("No clinics match the selected filters.")
else:
    display = filtered_clinics.copy()
    display["conversion_pct"] = (
        (display["total_visits"] / display["total_appointments"].replace(0, float("nan"))) * 100
    ).round(2).fillna(0.0)
    st.dataframe(display, use_container_width=True, hide_index=True)
