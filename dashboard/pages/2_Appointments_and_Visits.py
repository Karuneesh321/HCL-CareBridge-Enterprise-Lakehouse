import sys
from pathlib import Path
import streamlit as st
ROOT=Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
from dashboard.data_access import DashboardDataError,fetch_view
from dashboard.ui import apply_theme,hero,kpi_row,empty,csv_download
st.set_page_config(page_title="Appointments & Visits | CareBridge",layout="wide");apply_theme();hero("Appointments & Visits","Operational performance across status, channel and clinic conversion.")
@st.cache_data(ttl=60,show_spinner=False)
def load():return fetch_view("appointment_summary"),fetch_view("clinic_performance")
try:
    with st.spinner("Loading appointment analytics..."):a,c=load()
except DashboardDataError as e:st.error(str(e));st.stop()
statuses=sorted(a.appointment_status.dropna().unique()) if not a.empty else [];channels=sorted(a.booking_channel.dropna().unique()) if not a.empty else [];names=sorted(c.clinic_name.dropna().unique()) if not c.empty else []
with st.sidebar:st.header("Filters");s=st.multiselect("Status",statuses,default=statuses);ch=st.multiselect("Booking channel",channels,default=channels);n=st.multiselect("Clinic",names,default=names)
af=a[(a.appointment_status.isin(s) if s else True)&(a.booking_channel.isin(ch) if ch else True)];cf=c[c.clinic_name.isin(n)] if n else c
kpi_row([("Appointments",f"{int(af.total_appointments.sum()) if not af.empty else 0:,}"),("Visits",f"{int(cf.total_visits.sum()) if not cf.empty else 0:,}"),("Clinics",f"{len(cf):,}"),("Visit conversion",f"{cf.total_visits.sum()/cf.total_appointments.sum()*100 if not cf.empty and cf.total_appointments.sum() else 0:.1f}%")])
left,right=st.columns(2)
with left:st.subheader("Appointment status distribution");empty("No appointments match the filters.") if af.empty else st.bar_chart(af.groupby("appointment_status").total_appointments.sum())
with right:st.subheader("Booking channel analysis");empty("No channels match the filters.") if af.empty else st.bar_chart(af.groupby("booking_channel").total_appointments.sum())
st.subheader("Clinic-wise performance")
if cf.empty:empty("No clinics match the filters.")
else:
    cf=cf.copy();cf["conversion_pct"]=(cf.total_visits/cf.total_appointments.replace(0,float("nan"))*100).fillna(0).round(1);st.dataframe(cf,use_container_width=True,hide_index=True);csv_download(cf,"Download performance CSV","carebridge_appointments.csv","appointments-csv")
