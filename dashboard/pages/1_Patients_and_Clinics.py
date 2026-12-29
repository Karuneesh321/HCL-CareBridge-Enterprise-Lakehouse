import sys
from pathlib import Path
import pandas as pd
import streamlit as st
ROOT=Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path: sys.path.insert(0,str(ROOT))
from dashboard.data_access import DashboardDataError,fetch_view
from dashboard.ui import apply_theme,hero,kpi_row,empty,csv_download
st.set_page_config(page_title="Patients & Clinics | CareBridge",layout="wide");apply_theme();hero("Patients & Clinics","Privacy-safe visibility into registration and clinic operations.")
@st.cache_data(ttl=60,show_spinner=False)
def load(): return fetch_view("analytics_patient_view"),fetch_view("clinic_performance")
try:
    with st.spinner("Loading patient and clinic analytics..."): p,c=load()
except DashboardDataError as e: st.error(str(e));st.stop()
cities=sorted(p.city.dropna().unique()) if not p.empty else []; names=sorted(c.clinic_name.dropna().unique()) if not c.empty else []
with st.sidebar: st.header("Filters"); cities_sel=st.multiselect("City",cities,default=cities); names_sel=st.multiselect("Clinic",names,default=names)
pf=p.copy();cf=c.copy()
if not pf.empty:
    pf["registration_date"]=pd.to_datetime(pf.registration_date)
    if cities_sel: pf=pf[pf.city.isin(cities_sel)]
if names_sel: cf=cf[cf.clinic_name.isin(names_sel)]
kpi_row([("Registered patients",f"{len(pf):,}"),("Cities",f"{pf.city.nunique() if not pf.empty else 0:,}"),("Clinics",f"{len(cf):,}"),("Appointments",f"{int(cf.total_appointments.sum()) if not cf.empty else 0:,}")])
left,right=st.columns(2)
with left: st.subheader("Patient registrations over time");empty("No registrations match the filters.") if pf.empty else st.line_chart(pf.groupby(pf.registration_date.dt.to_period("M").astype(str)).size().rename("registrations"))
with right: st.subheader("Patient distribution by city");empty("No city data available.") if pf.empty else st.bar_chart(pf.city.value_counts())
st.subheader("Clinic performance comparison");empty("No clinics match the filters.") if cf.empty else st.bar_chart(cf.set_index("clinic_name")[["total_appointments","total_visits"]])
st.subheader("Privacy-safe patient summary");empty("No patient records match the filters.") if pf.empty else (st.dataframe(pf[["patient_id","city","registration_date","source_system"]],use_container_width=True,hide_index=True),csv_download(pf,"Download patient CSV","carebridge_patients.csv","patients-csv"))
