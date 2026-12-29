import sys
from pathlib import Path
import pandas as pd
import streamlit as st
ROOT=Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
from dashboard.data_access import DashboardDataError,fetch_view
from dashboard.ui import apply_theme,hero,kpi_row,empty,csv_download
st.set_page_config(page_title="Revenue & Collections | CareBridge",layout="wide");apply_theme();hero("Revenue & Collections","Financial performance, successful payments and outstanding balances.")
@st.cache_data(ttl=60,show_spinner=False)
def load():return tuple(fetch_view(v) for v in ("monthly_revenue","clinic_revenue","payment_collection_summary","payment_status_summary"))
try:
    with st.spinner("Loading revenue analytics..."):m,cr,col,ps=load()
except DashboardDataError as e:st.error(str(e));st.stop()
names=sorted(cr.clinic_name.dropna().unique()) if not cr.empty else [];statuses=sorted(ps.payment_status.dropna().unique()) if not ps.empty else []
with st.sidebar:st.header("Filters");n=st.multiselect("Clinic",names,default=names);s=st.multiselect("Payment status",statuses,default=statuses)
cf=cr[cr.clinic_name.isin(n)] if n else cr;pf=ps[ps.payment_status.isin(s)] if s else ps;col=col.copy()
if not col.empty:
    col["bill_date"]=pd.to_datetime(col.bill_date);dates=st.sidebar.date_input("Bill date",(col.bill_date.min().date(),col.bill_date.max().date()))
    if isinstance(dates,tuple) and len(dates)==2:col=col[col.bill_date.dt.date.between(dates[0],dates[1])]
billed=col.net_amount.sum() if not col.empty else 0;paid=col.amount_paid.sum() if not col.empty else 0;out=col.outstanding_amount.sum() if not col.empty else 0
kpi_row([("Billed revenue",f"${billed:,.2f}"),("Successful payments",f"${paid:,.2f}"),("Outstanding",f"${out:,.2f}"),("Collection rate",f"{paid/billed*100 if billed else 0:.1f}%")])
st.subheader("Monthly revenue trends");empty("No monthly revenue available.") if m.empty else st.line_chart(m.set_index("revenue_month")[["gross_revenue","total_discount","net_revenue"]])
left,right=st.columns(2)
with left:st.subheader("Clinic revenue comparison");empty("No clinics match the filters.") if cf.empty else st.bar_chart(cf.set_index("clinic_name").total_net_revenue)
with right:st.subheader("Payment status distribution");empty("No statuses match the filters.") if pf.empty else st.bar_chart(pf.set_index("payment_status").total_payment_amount)
st.subheader("Bill-level collection detail");empty("No billing records match the date range.") if col.empty else (st.dataframe(col.head(500),use_container_width=True,hide_index=True),csv_download(col,"Download collection CSV","carebridge_collections.csv","collections-csv"))
