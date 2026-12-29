"""Patients and Clinics analytics page (privacy-safe MySQL views)."""

import sys
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dashboard.data_access import DashboardDataError, fetch_view

st.set_page_config(page_title="Patients & Clinics | CareBridge", layout="wide")
st.title("Patients & Clinics Analytics")
st.caption("Reads `analytics_patient_view` (excludes full name and date of birth) and `clinic_performance`.")

with st.spinner("Loading patient and clinic analytics..."):
    try:
        patients_df = fetch_view("analytics_patient_view")
        clinics_df = fetch_view("clinic_performance")
    except DashboardDataError as error:
        st.error(str(error))
        st.stop()

if patients_df.empty and clinics_df.empty:
    st.warning("No patient or clinic data found in MySQL analytics views.")
    st.stop()

with st.sidebar:
    st.header("Filters")
    cities = sorted(patients_df["city"].dropna().unique().tolist()) if not patients_df.empty else []
    selected_cities = st.multiselect("City", cities, default=cities)
    clinic_names = sorted(clinics_df["clinic_name"].dropna().unique().tolist()) if not clinics_df.empty else []
    selected_clinics = st.multiselect("Clinic", clinic_names, default=clinic_names)
    sources = sorted(patients_df["source_system"].dropna().unique().tolist()) if not patients_df.empty else []
    selected_sources = st.multiselect("Source System", sources, default=sources)

filtered_patients = patients_df.copy()
if not filtered_patients.empty:
    filtered_patients["registration_date"] = pd.to_datetime(filtered_patients["registration_date"])
    if selected_cities:
        filtered_patients = filtered_patients[filtered_patients["city"].isin(selected_cities)]
    if selected_sources:
        filtered_patients = filtered_patients[filtered_patients["source_system"].isin(selected_sources)]

    min_date = filtered_patients["registration_date"].min()
    max_date = filtered_patients["registration_date"].max()
    if pd.notna(min_date) and pd.notna(max_date):
        date_range = st.sidebar.date_input(
            "Registration Date Range",
            value=(min_date.date(), max_date.date()),
        )
        if isinstance(date_range, tuple) and len(date_range) == 2:
            filtered_patients = filtered_patients[
                (filtered_patients["registration_date"].dt.date >= date_range[0])
                & (filtered_patients["registration_date"].dt.date <= date_range[1])
            ]

filtered_clinics = clinics_df.copy()
if not filtered_clinics.empty:
    if selected_cities:
        filtered_clinics = filtered_clinics[filtered_clinics["city"].isin(selected_cities)]
    if selected_clinics:
        filtered_clinics = filtered_clinics[filtered_clinics["clinic_name"].isin(selected_clinics)]

st.subheader("Patient Distribution by City")
if filtered_patients.empty:
    st.info("No patients match the selected filters.")
else:
    st.bar_chart(filtered_patients["city"].value_counts())
    st.caption(f"Showing {len(filtered_patients):,} anonymized patient records.")

st.divider()
st.subheader("Clinic Performance Comparison")
if filtered_clinics.empty:
    st.info("No clinics match the selected filters.")
else:
    st.bar_chart(
        filtered_clinics.set_index("clinic_name")[["total_appointments", "total_visits"]]
    )
    st.dataframe(filtered_clinics, use_container_width=True, hide_index=True)
