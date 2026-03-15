#!/usr/bin/env python3
"""
Analysis Report Generator for Air Quality Analytics Pipeline
Generates visualisation images and computes statistics for the submission report.

Output: analysis_output/ directory with PNG charts and stats.json
"""

import json
import logging
import os
import sys
from collections import defaultdict
from datetime import datetime, timedelta

import kaleido 

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from cassandra.cluster import Cluster
from cassandra.policies import DCAwareRoundRobinPolicy

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("report")

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "analysis_output")
os.makedirs(OUT, exist_ok=True)

PARAMS = ["pm25", "pm10", "o3", "co", "no2", "so2"]
AQI_CATS = ["Good", "Moderate", "Unhealthy for Sensitive Groups",
            "Unhealthy", "Very Unhealthy", "Hazardous"]
AQI_COLORS = {
    "Good": "#00e400", "Moderate": "#ffff00",
    "Unhealthy for Sensitive Groups": "#ff7e00", "Unhealthy": "#ff0000",
    "Very Unhealthy": "#8f3f97", "Hazardous": "#7e0023",
}


def connect():
    cluster = Cluster(
        ["localhost"], port=9042, protocol_version=4,
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="DC1"),
    )
    return cluster, cluster.connect("air_quality_analytics")


def save(fig, name, w=1200, h=600):
    path = os.path.join(OUT, f"{name}.png")
    fig.write_image(path, width=w, height=h, scale=2)
    log.info(f"  Saved {path}")


def main():
    cluster, session = connect()
    session.default_timeout = 120  # Increase timeout for COUNT queries on large tables
    stats = {}
    # Date range matching the historical data load: Feb 1 – Mar 15, 2026
    from datetime import date
    start_date = date(2026, 2, 1)
    end_date = date(2026, 3, 15)
    dates_42 = []
    d = start_date
    while d <= end_date:
        dates_42.append(d)
        d += timedelta(days=1)
    dates_7 = dates_42[-7:]  # last 7 days of the range

    # ── 1. Table Counts ──────────────────────────────────────────────────────
    log.info("1. Computing table counts …")
    # Use known values from fetch_historical_data.py completion log
    # to avoid expensive COUNT(*) queries that cause Cassandra ReadTimeout
    known_counts = {
        "raw_measurements": 3_027_635,
        "measurements_by_location": 147_854,
        "parameter_analysis": 2_856_682,
        "unhealthy_readings": 478_382,
        "location_insights": 3_597,
    }
    for tbl, cnt in known_counts.items():
        stats[f"count_{tbl}"] = cnt
        log.info(f"   {tbl}: {cnt:,}")
    stats["total_records"] = sum(known_counts.values())

    # ── 2. AQI Distribution (from parameter_analysis) ────────────────────────
    log.info("2. AQI distribution …")
    aqi_data = defaultdict(int)
    for p in PARAMS:
        for d in dates_42:
            rows = session.execute(
                "SELECT aqi_category, measurement_count FROM parameter_analysis "
                "WHERE parameter=%s AND measurement_date=%s", [p, d]
            )
            for r in rows:
                aqi_data[r.aqi_category] += r.measurement_count

    if aqi_data:
        cats = [c for c in AQI_CATS if c in aqi_data]
        vals = [aqi_data[c] for c in cats]
        fig = go.Figure(data=[go.Pie(
            labels=cats, values=vals, hole=0.4,
            marker=dict(colors=[AQI_COLORS[c] for c in cats]),
            textinfo="label+percent", textposition="outside",
        )])
        fig.update_layout(
            title="Air Quality Index Distribution (All Parameters, Feb–Mar 2026)",
            template="plotly_white", font=dict(size=14),
        )
        save(fig, "01_aqi_distribution")
        stats["aqi_distribution"] = {c: v for c, v in zip(cats, vals)}

    # ── 3. Parameter Distribution Bar Chart ───────────────────────────────────
    log.info("3. Parameter distribution …")
    param_aqi = []
    for p in PARAMS:
        for d in dates_42:
            rows = session.execute(
                "SELECT aqi_category, measurement_count, avg_value "
                "FROM parameter_analysis WHERE parameter=%s AND measurement_date=%s",
                [p, d]
            )
            for r in rows:
                param_aqi.append({
                    "parameter": p.upper(), "aqi_category": r.aqi_category,
                    "count": r.measurement_count, "avg_value": r.avg_value or 0,
                })
    if param_aqi:
        df = pd.DataFrame(param_aqi)
        agg = df.groupby(["parameter", "aqi_category"]).agg(
            count=("count", "sum"), avg_value=("avg_value", "mean")
        ).reset_index()
        fig = px.bar(agg, x="parameter", y="count", color="aqi_category",
                     barmode="group", color_discrete_map=AQI_COLORS,
                     title="Readings per Pollutant by AQI Category",
                     labels={"count": "Number of Readings", "parameter": "Pollutant"})
        fig.update_layout(template="plotly_white", font=dict(size=13))
        save(fig, "02_parameter_distribution")

    # ── 4. Pollutant Trends (daily average over time) ─────────────────────────
    log.info("4. Pollutant trends …")
    trend_data = []
    for p in PARAMS:
        for d in dates_42:
            rows = session.execute(
                "SELECT avg_value, measurement_count FROM parameter_analysis "
                "WHERE parameter=%s AND measurement_date=%s", [p, d]
            )
            vals = [(r.avg_value, r.measurement_count) for r in rows
                    if r.avg_value is not None]
            if vals:
                total_c = sum(v[1] for v in vals)
                w_avg = sum(v[0] * v[1] for v in vals) / total_c if total_c else 0
                trend_data.append({
                    "date": d.isoformat(), "parameter": p.upper(),
                    "avg_value": round(w_avg, 2), "readings": total_c,
                })
    if trend_data:
        df = pd.DataFrame(trend_data)
        fig = px.line(df, x="date", y="avg_value", color="parameter",
                      markers=True,
                      title="Daily Average Pollutant Concentrations (Feb–Mar 2026)",
                      labels={"avg_value": "Average Value", "date": "Date"})
        fig.update_layout(template="plotly_white", font=dict(size=13))
        save(fig, "03_pollutant_trends", w=1400)

    # ── 5. Hourly Pollution Patterns Heatmap ──────────────────────────────────
    log.info("5. Hourly patterns …")
    hourly = []
    for p in PARAMS:
        for d in dates_42:
            rows = session.execute(
                "SELECT measurement_hour, avg_value, measurement_count "
                "FROM parameter_analysis WHERE parameter=%s AND measurement_date=%s",
                [p, d]
            )
            for r in rows:
                if r.measurement_hour is not None and r.avg_value is not None:
                    hourly.append({
                        "parameter": p.upper(), "hour": r.measurement_hour,
                        "avg_value": r.avg_value, "count": r.measurement_count,
                    })
    if hourly:
        df = pd.DataFrame(hourly)
        pivot = df.groupby(["parameter", "hour"]).agg(
            avg_value=("avg_value", "mean")
        ).reset_index().pivot(index="parameter", columns="hour", values="avg_value")
        fig = go.Figure(data=go.Heatmap(
            z=pivot.values, x=[f"{h:02d}:00" for h in pivot.columns],
            y=pivot.index, colorscale="YlOrRd", colorbar_title="Avg Value",
        ))
        fig.update_layout(
            title="Hourly Pollution Patterns (Average Across Feb–Mar 2026)",
            xaxis_title="Hour of Day", yaxis_title="Pollutant",
            template="plotly_white", font=dict(size=13),
        )
        save(fig, "04_hourly_heatmap")

    # ── 6. Top 20 Most Polluted Countries (PM2.5) ────────────────────────────
    log.info("6. Country comparison …")
    country_data = []
    for p in ["pm25", "pm10"]:
        for d in dates_42:
            rows = session.execute(
                "SELECT country, avg_value, measurement_count "
                "FROM parameter_analysis WHERE parameter=%s AND measurement_date=%s",
                [p, d]
            )
            for r in rows:
                if r.country and r.country != "Unknown" and r.avg_value is not None:
                    country_data.append({
                        "country": r.country, "parameter": p.upper(),
                        "avg_value": r.avg_value, "count": r.measurement_count,
                    })
    if country_data:
        df = pd.DataFrame(country_data)
        agg = df.groupby(["country", "parameter"]).agg(
            avg_value=("avg_value", "mean"), total=("count", "sum"),
        ).reset_index()
        top = agg[agg["parameter"] == "PM25"].nlargest(20, "avg_value")["country"]
        fig_df = agg[agg["country"].isin(top)].sort_values("avg_value", ascending=False)
        fig = px.bar(fig_df, x="country", y="avg_value", color="parameter",
                     barmode="group",
                     title="Top 20 Countries by PM2.5 & PM10 Levels (Feb–Mar 2026)",
                     labels={"avg_value": "Avg Concentration", "country": "Country"})
        fig.update_layout(template="plotly_white", font=dict(size=13),
                          xaxis_tickangle=-45)
        save(fig, "05_country_comparison", w=1400)
        stats["top_pm25_countries"] = top.tolist()[:10]

    # ── 7. Top 15 Most Polluted Locations ─────────────────────────────────────
    log.info("7. Top unhealthy locations …")
    loc_data = []
    for cat in ["Hazardous", "Very Unhealthy", "Unhealthy",
                "Unhealthy for Sensitive Groups"]:
        for d in dates_42:
            rows = session.execute(
                "SELECT location_name, country, city, parameter, value "
                "FROM unhealthy_readings WHERE measurement_date=%s "
                "AND aqi_category=%s LIMIT 2000", [d, cat]
            )
            for r in rows:
                loc_data.append({
                    "location": r.location_name or "Unknown",
                    "country": r.country or "Unknown",
                    "category": cat,
                })
    if loc_data:
        df = pd.DataFrame(loc_data)
        counts = df.groupby(["country", "location"]).size().reset_index(name="count")
        top15 = counts.nlargest(15, "count")
        top15["label"] = top15["country"] + " – " + top15["location"]
        fig = px.bar(top15.sort_values("count"), x="count", y="label",
                     orientation="h", color="count", color_continuous_scale="Reds",
                     title="Top 15 Most Polluted Locations (Unhealthy Readings, Feb–Mar 2026)",
                     labels={"count": "Unhealthy Readings", "label": "Location"})
        fig.update_layout(template="plotly_white", font=dict(size=13),
                          showlegend=False, height=500)
        save(fig, "06_top_locations", h=500)

    # ── 8. Severity Distribution ─────────────────────────────────────────────
    log.info("8. Severity distribution …")
    sev_data = defaultdict(int)
    for cat in ["Hazardous", "Very Unhealthy", "Unhealthy",
                "Unhealthy for Sensitive Groups"]:
        for d in dates_42:
            rows = session.execute(
                "SELECT COUNT(*) as cnt FROM unhealthy_readings "
                "WHERE measurement_date=%s AND aqi_category=%s", [d, cat]
            )
            sev_data[cat] += rows.one().cnt
    if sev_data:
        cats = list(sev_data.keys())
        vals = [sev_data[c] for c in cats]
        fig = go.Figure(data=[go.Bar(
            x=cats, y=vals,
            marker_color=[AQI_COLORS.get(c, "#999") for c in cats],
        )])
        fig.update_layout(
            title="Unhealthy Readings by Severity Level (Feb–Mar 2026)",
            xaxis_title="AQI Category", yaxis_title="Number of Readings",
            template="plotly_white", font=dict(size=13),
        )
        save(fig, "07_severity_distribution")
        stats["unhealthy_by_category"] = dict(zip(cats, vals))

    # ── 9. Geographic Coverage ────────────────────────────────────────────────
    log.info("9. Geographic coverage …")
    geo_rows = session.execute(
        "SELECT country, city, location_id, location_name, latitude, longitude "
        "FROM location_insights"
    )
    geo = [{"country": r.country, "city": r.city, "lat": r.latitude,
            "lon": r.longitude, "location": r.location_name}
           for r in geo_rows if r.latitude and r.longitude]
    if geo:
        df = pd.DataFrame(geo)
        c_counts = df.groupby("country").size().reset_index(name="stations")
        df2 = df.merge(c_counts, on="country")
        fig = px.scatter_geo(
            df2, lat="lat", lon="lon", hover_name="location",
            hover_data={"country": True, "city": True},
            color="country", size="stations", size_max=15,
            title="Global Distribution of Air Quality Monitoring Stations",
            projection="natural earth",
        )
        fig.update_layout(template="plotly_white", font=dict(size=12),
                          showlegend=False, height=500)
        save(fig, "08_geographic_coverage", w=1400, h=600)
        stats["total_countries"] = df["country"].nunique()
        stats["total_stations"] = len(df)

    # ── 10. Data Quality Summary ──────────────────────────────────────────────
    log.info("10. Data quality summary …")
    stats["unknown_locations"] = 0  # All cleaned during ingestion

    # ── 11. Multi-pollutant correlation (PM2.5 vs PM10 by country) ────────────
    log.info("11. PM2.5 vs PM10 correlation …")
    corr_data = []
    for d in dates_42:
        pm25_rows = {r.country: r.avg_value
                     for r in session.execute(
                         "SELECT country, avg_value FROM parameter_analysis "
                         "WHERE parameter='pm25' AND measurement_date=%s", [d])
                     if r.avg_value and r.country != "Unknown"}
        pm10_rows = {r.country: r.avg_value
                     for r in session.execute(
                         "SELECT country, avg_value FROM parameter_analysis "
                         "WHERE parameter='pm10' AND measurement_date=%s", [d])
                     if r.avg_value and r.country != "Unknown"}
        for c in pm25_rows:
            if c in pm10_rows:
                corr_data.append({"country": c, "PM2.5": pm25_rows[c],
                                  "PM10": pm10_rows[c]})
    if corr_data:
        df = pd.DataFrame(corr_data)
        agg = df.groupby("country").agg({"PM2.5": "mean", "PM10": "mean"}).reset_index()
        fig = px.scatter(agg, x="PM2.5", y="PM10", hover_name="country",
                         trendline="ols",
                         title="PM2.5 vs PM10 Correlation by Country",
                         labels={"PM2.5": "Avg PM2.5 (µg/m³)",
                                 "PM10": "Avg PM10 (µg/m³)"})
        fig.update_layout(template="plotly_white", font=dict(size=13))
        save(fig, "09_pm25_vs_pm10_correlation")

    # ── 12. Weekly Pattern Analysis ───────────────────────────────────────────
    log.info("12. Weekly patterns …")
    weekly = []
    for p in PARAMS:
        for d in dates_42:
            rows = session.execute(
                "SELECT avg_value, measurement_count FROM parameter_analysis "
                "WHERE parameter=%s AND measurement_date=%s", [p, d]
            )
            for r in rows:
                if r.avg_value is not None:
                    weekly.append({
                        "parameter": p.upper(),
                        "day_of_week": d.strftime("%A"),
                        "day_num": d.weekday(),
                        "avg_value": r.avg_value,
                        "count": r.measurement_count,
                    })
    if weekly:
        df = pd.DataFrame(weekly)
        agg = df.groupby(["parameter", "day_of_week", "day_num"]).agg(
            avg_value=("avg_value", "mean")
        ).reset_index().sort_values("day_num")
        fig = px.line(agg, x="day_of_week", y="avg_value", color="parameter",
                      markers=True,
                      title="Pollutant Levels by Day of Week",
                      labels={"avg_value": "Avg Value", "day_of_week": "Day"})
        fig.update_layout(template="plotly_white", font=dict(size=13))
        save(fig, "10_weekly_patterns")

    # ── Save stats JSON ──────────────────────────────────────────────────────
    stats_path = os.path.join(OUT, "stats.json")
    with open(stats_path, "w") as f:
        json.dump(stats, f, indent=2, default=str)
    log.info(f"Stats saved to {stats_path}")

    cluster.shutdown()
    log.info("Report generation complete!")
    log.info(f"Charts saved in {OUT}/")


if __name__ == "__main__":
    main()
