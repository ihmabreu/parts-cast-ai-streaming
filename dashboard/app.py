"""Live PartsCast dashboard backed by Confluent Lightning Tables."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import requests
import streamlit as st
from dotenv import load_dotenv
from streamlit_autorefresh import st_autorefresh

# `streamlit run` puts only this file's folder on sys.path; add the repo root for package imports.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from dashboard.lightning_api import query_table  # noqa: E402
from dashboard.recommendations import parse_recommendation  # noqa: E402
from producer.producer import ROOT  # noqa: E402

load_dotenv(ROOT / ".env")

st.set_page_config(page_title="PartsCast", page_icon="📦", layout="wide")
st.title("PartsCast")
st.caption("Synthetic demand forecasts and reorder recommendations — no orders are placed.")
st_autorefresh(interval=int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5")) * 1000, key="partscast_refresh")


def load_table(sql: str) -> tuple[pd.DataFrame, str | None]:
    """Load a Lightning Table; a table with no data yet is treated as empty, not as an error."""
    try:
        return pd.DataFrame(query_table(sql)), None
    except RuntimeError as error:
        if "not yet available" in str(error):
            return pd.DataFrame(), None
        return pd.DataFrame(), str(error)
    except (TimeoutError, ValueError, requests.RequestException) as error:
        return pd.DataFrame(), str(error)


inventory, inventory_error = load_table(
    "SELECT part_id, warehouse_id, on_hand, updated_at FROM inventory LIMIT 50"
)
forecasts, forecasts_error = load_table(
    "SELECT part_id, warehouse_id, window_start, forecast_ts, forecast_mean, "
    "forecast_q10 AS forecast_lower_bound, forecast_q90 AS forecast_upper_bound "
    "FROM demand_forecast ORDER BY forecast_ts DESC LIMIT 50"
)
decisions, decisions_error = load_table(
    "SELECT part_id, warehouse_id, forecast_ts, status, response "
    "FROM reorder_decisions ORDER BY forecast_ts DESC LIMIT 50"
)

left, right = st.columns(2)
with left:
    st.subheader("Current inventory")
    if inventory_error:
        st.error(f"Could not load inventory: {inventory_error}")
    elif inventory.empty:
        st.info("No inventory records yet. Start the producer.")
    else:
        # A Lightning Table can briefly return older versions of a key, so keep the latest row per part.
        inventory = inventory.sort_values("updated_at").drop_duplicates(["part_id", "warehouse_id"], keep="last")
        st.dataframe(inventory, width="stretch", hide_index=True)

with right:
    st.subheader("Latest demand forecasts")
    if forecasts_error:
        st.error(f"Could not load forecasts: {forecasts_error}")
    elif forecasts.empty:
        st.info("No forecast records yet. Wait for the event-time windows to close.")
    else:
        numeric = pd.to_numeric(forecasts["forecast_mean"], errors="coerce")
        forecasts["forecast_mean"] = numeric
        chart = forecasts.dropna(subset=["forecast_mean"]).sort_values("forecast_ts")
        if not chart.empty:
            st.line_chart(chart, x="forecast_ts", y="forecast_mean", color="part_id")
        st.dataframe(forecasts, width="stretch", hide_index=True)

st.subheader("Agent recommendations")
if decisions_error:
    st.error(f"Could not load agent decisions: {decisions_error}")
elif decisions.empty:
    st.info("No agent decisions yet. Confirm the Flink agent statement is running and inject a demand spike.")
else:
    parsed = pd.DataFrame([parse_recommendation(response) for response in decisions["response"]])
    table = pd.concat([decisions.drop(columns=["response"]), parsed], axis=1)
    st.dataframe(
        table[["forecast_ts", "part_id", "warehouse_id", "status", "decision", "recommended_quantity", "rationale"]],
        width="stretch",
        hide_index=True,
    )
    with st.expander("Raw agent responses"):
        for _, row in decisions.iterrows():
            st.markdown(f"**{row['forecast_ts']} — {row['part_id']}**")
            st.code(row["response"] or "", language="json")
