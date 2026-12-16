"""Lakehouse dashboard: reads gold and quality Delta tables directly (delta-rs, no Spark)."""

import os

import pandas as pd
import plotly.express as px
import streamlit as st
from deltalake import DeltaTable

LAKE = os.environ.get("LAKE", "/data/lake")
# Fixed color per service (Okabe-Ito, colorblind-safe); color follows the entity, never its rank.
SERVICE_COLORS = {
    "uber": "#0072B2",
    "lyft": "#E69F00",
    "yellow": "#009E73",
    "via": "#CC79A7",
    "juno": "#56B4E9",
    "other_app": "#999999",
}

st.set_page_config(page_title="NYC trips lakehouse", layout="wide")


@st.cache_data(ttl=30)
def load(path, columns=None):
    full = f"{LAKE}/{path}"
    if not os.path.exists(full):
        return pd.DataFrame()
    return DeltaTable(full).to_pandas(columns=columns)


def style(fig, y_title):
    fig.update_layout(
        margin={"l": 10, "r": 10, "t": 30, "b": 10},
        legend_title_text="",
        yaxis_title=y_title,
        xaxis_title="",
        plot_bgcolor="white",
        hovermode="x unified",
        height=360,
    )
    fig.update_xaxes(showgrid=False)
    fig.update_yaxes(gridcolor="#EEEEEE")
    fig.update_traces(line_width=2, selector={"type": "scatter"})
    return fig


st.title("NYC trips lakehouse")
st.caption("Showcase on public NYC TLC trip records. Bronze -> silver -> gold on Delta Lake, plus a live Kafka stream.")
overview, forecast, live, quality = st.tabs(["Overview", "Demand forecast", "Live stream", "Data quality"])

with overview:
    kpis = load("gold/daily_service_kpis")
    if kpis.empty:
        st.info("Run the pipeline first.")
    else:
        kpis["pickup_date"] = pd.to_datetime(kpis["pickup_date"])
        daily = kpis.groupby("pickup_date")["trips"].sum()
        full = daily[daily >= 0.5 * daily.median()].index  # drop edge days holding a few stray trips
        kpis = kpis[kpis.pickup_date.between(full.min(), full.max())]
        c = st.columns(4)
        c[0].metric("Trips in silver", f"{kpis['trips'].sum() / 1e6:,.1f} M")
        c[1].metric("Days", f"{kpis['pickup_date'].nunique():,}")
        c[2].metric("Revenue", f"USD {kpis['revenue'].sum() / 1e9:,.2f} B")
        apps = kpis[kpis.service.isin(["uber", "lyft"])]
        c[3].metric("Median app wait", f"{apps['median_wait_s'].median() / 60:.1f} min")
        weeks = kpis.set_index("pickup_date").groupby("service")["trips"].resample("W")
        weekly = weeks.sum().reset_index().merge(weeks.count().rename("days").reset_index())
        weekly = weekly[weekly.days == 7]  # full weeks only: partial weeks at the edges read as drops
        st.plotly_chart(
            style(
                px.line(
                    weekly,
                    x="pickup_date",
                    y="trips",
                    color="service",
                    color_discrete_map=SERVICE_COLORS,
                    title="Trips per week by service",
                ),
                "trips per week",
            ),
            width="stretch",
        )
        share = apps.groupby("service")["driver_pay_share"].mean().reset_index()
        st.plotly_chart(
            style(
                px.bar(
                    share,
                    x="service",
                    y="driver_pay_share",
                    color="service",
                    color_discrete_map=SERVICE_COLORS,
                    title="Share of base fare paid to drivers",
                ),
                "driver pay / fare",
            ),
            width="stretch",
        )

with forecast:
    f = load("gold/demand_forecast")
    if f.empty:
        st.info("Run the forecast job.")
    else:
        names = load("gold/zone_hour_demand", ["pu_zone", "zone_name"]).drop_duplicates().set_index("pu_zone")["zone_name"]
        zones = sorted(f["zone"].unique(), key=lambda z: -f[f.zone == z]["trips"].fillna(0).sum())
        z = st.selectbox("Pickup zone", zones, format_func=lambda x: f"{names.get(x, x)} ({x})")
        d = f[f.zone == z].sort_values("ts")
        tail = d[d.ts >= d.ts.max() - pd.Timedelta(days=21)]
        long = tail.melt(id_vars=["ts"], value_vars=["trips", "forecast", "seasonal_naive"], var_name="series").dropna()
        long["series"] = long["series"].map(
            {"trips": "actual", "forecast": "model", "seasonal_naive": "same hour last week"}
        )
        fig = px.line(
            long,
            x="ts",
            y="value",
            color="series",
            title="Hourly pickups: last 2 backtest weeks and next 7 days",
            color_discrete_map={"actual": "#222222", "model": "#0072B2", "same hour last week": "#BBBBBB"},
        )
        fig.add_vline(x=d[d.kind == "forecast"].ts.min(), line_dash="dot", line_color="#888888")
        st.plotly_chart(style(fig, "pickups per hour"), width="stretch")
        bt = f[f.kind == "backtest"]
        wape = lambda y, p: (abs(y - p)).sum() / y.sum()
        c = st.columns(3)
        c[0].metric("WAPE, model (28-day backtest, 50 zones)", f"{wape(bt.trips, bt.forecast):.1%}")
        c[1].metric("WAPE, same hour last week", f"{wape(bt.trips, bt.seasonal_naive):.1%}")
        c[2].metric("Model version", int(f["model_version"].iloc[0]))

with live:
    lz = load("gold/live_zone_demand")
    lag = load("quality/stream_lag")
    if lz.empty:
        st.info("Start the producer and the stream job.")
    else:
        names = load("gold/zone_hour_demand", ["pu_zone", "zone_name"]).drop_duplicates().set_index("pu_zone")["zone_name"]
        latest = lz[lz.window_start == lz.window_start.max()].nlargest(12, "trips")
        latest["zone"] = latest.pu_zone.map(names).fillna(latest.pu_zone.astype(str))
        fig = px.bar(
            latest.sort_values("trips"),
            x="trips",
            y="zone",
            orientation="h",
            title=f"Busiest zones, window from {latest.window_start.max():%H:%M}",
            color_discrete_sequence=["#0072B2"],
        )
        st.plotly_chart(style(fig, ""), width="stretch")
        if not lag.empty:
            c = st.columns(3)
            c[0].metric("Events in gold", f"{int(lz.trips.sum()):,}")
            c[1].metric("End-to-end lag p50", f"{lag.p50.median() / 1000:.1f} s")
            c[2].metric("End-to-end lag p95", f"{lag.p95.quantile(0.95) / 1000:.1f} s")

with quality:
    qpath = f"{LAKE}/quality/trips_quarantine"
    if not os.path.exists(qpath):
        st.info("No quarantine yet.")
    else:
        import pyarrow as pa
        from deltalake import QueryBuilder

        def rows(path):
            adds = DeltaTable(f"{LAKE}/{path}").get_add_actions(flatten=True)
            return int(pa.record_batch(adds).column("num_records").to_numpy().sum())

        qb = QueryBuilder().register("q", DeltaTable(qpath))
        sql = "SELECT rule, count(*) AS failed FROM (SELECT unnest(_failed_rules) AS rule FROM q) GROUP BY rule"
        agg = pa.table(qb.execute(sql).read_all()).to_pandas().sort_values("failed", ascending=False)
        bronze_rows = rows("bronze/fhvhv") + rows("bronze/yellow")
        agg["failed_rate"] = agg.failed / bronze_rows
        c = st.columns(3)
        c[0].metric("Rows checked (bronze)", f"{bronze_rows / 1e6:,.1f} M")
        c[1].metric("Quarantined", f"{rows('quality/trips_quarantine') / 1e6:,.2f} M")
        c[2].metric("In silver", f"{rows('silver/trips') / 1e6:,.1f} M")
        fig = px.bar(
            agg,
            x="failed",
            y="rule",
            orientation="h",
            title="Quarantined rows by failed rule (a row can fail several)",
            color_discrete_sequence=["#D55E00"],
        )
        st.plotly_chart(style(fig, ""), width="stretch")
        st.dataframe(agg.assign(failed_rate=agg.failed_rate.map("{:.3%}".format)), hide_index=True, width="stretch")
        st.caption("Warn-only rules (speed over 90 mph) keep the row; their counts are in quality.expectation_metrics.")
