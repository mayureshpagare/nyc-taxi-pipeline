

from datetime import date

import altair as alt
import streamlit as st

from dashboard import queries as q
from src.common import target_month


st.set_page_config(page_title="NYC Yellow Taxi", layout="wide")

@st.cache_resource
def get_connection():
    return q.connect()

@st.cache_data(ttl=600)
def load_months() -> list[tuple[int,int]]:
    return q.available_months(get_connection().cursor())


@st.cache_data(ttl=600)
def load_month(year:int, month:int) -> dict:
    con = get_connection().cursor()
    return {
        "kpis": q.kpis(con, year, month),
        "daily": q.daily_borough(con, year, month),
        "hourly": q.hourly_demand(con, year, month),
        "fare":q.fare_per_mile(con, year, month),
        "routes":q.top_routes(con, year, month),
        "quality":q.quality(con, year, month)
    }

def pct_change(current:float, previous:float | None) -> str | None:
    if not previous:
        return None
    return f"{(current-previous) / previous:+.1%}"

months= load_months()
if not months:
    st.error("No Gold data found. Run the pipeline for at least one month")
    st.stop()

year, month = st.sidebar.selectbox("Month", months, format_func=lambda ym: f"{ym[0]}-{ym[1]:02d}")
data = load_month(year, month)
prev_ym = target_month(date(year, month, 1), 1)
prev = load_month(*prev_ym)["kpis"] if prev_ym in months else None

st.title(f"NYC Yellow Taxi - {year}-{month:02d}")

# Trust Banner first
qc = data["quality"]
failed_errors = qc[(qc["severity"] == "error") & (qc["status"] == "fail")]
if qc.empty:
    st.warning("No quality results for this month. Run: python -m src.quality")
elif not failed_errors.empty:
    st.error(f"{len(failed_errors)} error-level check(s) failed. Don't trust these numbers yet.")
else:
    st.success("All error-level quality checks passed.")

# 2. KPI row
k = data["kpis"]
c1,c2,c3 = st.columns(3)
c1.metric("Trips", f"{k['trips']:,}", pct_change(k["trips"], prev and prev["trips"]))
c2.metric("Revenue", f"${k['revenue_usd']:,.2f}", pct_change(k["revenue_usd"], prev and prev["revenue_usd"]))
c3.metric("Fare per mile",f"${k['fare_per_mile']:.2f}", pct_change(k["fare_per_mile"], prev and prev["fare_per_mile"]))

st.subheader("Daily trips by pickup borough")
st.line_chart(data["daily"], x="trip_date", y="trips", color="pu_borough")

left, right = st.columns(2)

with left:
    st.subheader("Demand by day and hour")
    heat = alt.Chart(data["hourly"]).mark_rect().encode(
        x=alt.X("hour:O", title="Hour of Day"),
        y=alt.Y("day_name:N", sort=alt.EncodingSortField(field="day_of_week", op="min"),title=None),
        color = alt.Color("trips:Q", title="Trips"),
        tooltip=["day_name", "hour","trips"]
    )
    st.altair_chart(heat, width="stretch")

with right:
    st.subheader("Fare per mile by Pickup Borough")
    bars = alt.Chart(data["fare"]).mark_bar().encode(
        x=alt.X("fare_per_mile:Q", title="USD per mile"),
        y=alt.Y("pu_borough:N", sort="-x", title=None),
        tooltip=["pu_borough", alt.Tooltip("fare_per_mile:Q", format=".2f"), "trips_used"]
    )
    st.altair_chart(bars, width="stretch")

st.subheader("Top 10 routes")
st.dataframe(data["routes"], hide_index=True, width="stretch")

with st.expander("Data Quality Checks", expanded=not failed_errors.empty):
    st.dataframe(qc, hide_index=True, width="stretch")