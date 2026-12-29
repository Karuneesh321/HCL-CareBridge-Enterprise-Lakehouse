"""Shared presentation helpers for the CareBridge dashboard."""
import pandas as pd
import streamlit as st

def apply_theme():
    st.markdown("""<style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');
    html, body, [class*="css"] { font-family: Inter, sans-serif; }
    [data-testid="stSidebar"] { background:#102A43; } [data-testid="stSidebar"] * { color:#E6FFFA !important; }
    .hero { padding:1.2rem 0 1.5rem; } .eyebrow { color:#168AAD; font-size:.75rem; font-weight:700; letter-spacing:.12em; text-transform:uppercase; }
    .hero h1 { color:#102A43; font-size:2.25rem; margin:.2rem 0 .25rem; } .hero p { color:#627D98; margin:0; }
    .kpi { background:#fff; border:1px solid #D9E2EC; border-radius:14px; padding:1rem 1.1rem; box-shadow:0 5px 18px rgba(16,42,67,.07); min-height:108px; border-top:4px solid #16B8A6; }
    .kpi-label { color:#627D98; font-size:.78rem; font-weight:600; } .kpi-value { color:#102A43; font-size:1.55rem; font-weight:700; margin-top:.35rem; }
    </style>""", unsafe_allow_html=True)
def hero(title, subtitle, section="CareBridge Analytics"):
    st.markdown(f'<div class="hero"><div class="eyebrow">{section}</div><h1>{title}</h1><p>{subtitle}</p></div>', unsafe_allow_html=True)
def kpi_row(items):
    for col, (label, value) in zip(st.columns(len(items)), items):
        with col: st.markdown(f'<div class="kpi"><div class="kpi-label">{label}</div><div class="kpi-value">{value}</div></div>', unsafe_allow_html=True)
def empty(message): st.info(message)
def csv_download(df: pd.DataFrame, label, filename, key):
    if not df.empty: st.download_button(label, df.to_csv(index=False).encode("utf-8"), filename, "text/csv", key=key)
