#!/usr/bin/env python3
"""
Air Quality Analytics Dashboard
Real-time visualization of air quality data using Plotly and Dash
"""

import logging
from datetime import datetime, timedelta
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import dash
from dash import dcc, html, Input, Output, callback
import dash_bootstrap_components as dbc
from cassandra.cluster import Cluster
from cassandra.policies import DCAwareRoundRobinPolicy
import config

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

PARAMETERS = ['pm25', 'pm10', 'o3', 'co', 'no2', 'so2']
UNHEALTHY_CATEGORIES = [
    'Unhealthy for Sensitive Groups', 'Unhealthy', 'Very Unhealthy', 'Hazardous'
]
AQI_COLORS = {
    'Good': '#00e400', 'Moderate': '#ffff00',
    'Unhealthy for Sensitive Groups': '#ff7e00', 'Unhealthy': '#ff0000',
    'Very Unhealthy': '#8f3f97', 'Hazardous': '#7e0023'
}


class CassandraConnection:
    def __init__(self):
        self.cluster = Cluster(
            [config.CASSANDRA_HOST],
            port=config.CASSANDRA_PORT,
            protocol_version=4,
            load_balancing_policy=DCAwareRoundRobinPolicy(local_dc='DC1'),
            connect_timeout=10
        )
        self.session = self.cluster.connect(config.CASSANDRA_KEYSPACE)
        logger.info("Connected to Cassandra successfully")

    def execute(self, query_string, parameters=None):
        try:
            if parameters:
                return self.session.execute(query_string, parameters)
            return self.session.execute(query_string)
        except Exception as e:
            logger.error(f"Query error: {e}")
            return None

    def close(self):
        if self.session:
            self.session.shutdown()
        if self.cluster:
            self.cluster.shutdown()


class DashboardDataProvider:
    def __init__(self):
        self.db = CassandraConnection()

    def _recent_dates(self, days=30):
        from datetime import date as date_cls
        # Use the historical data range (Feb 1 – Mar 15, 2026)
        start = date_cls(2026, 2, 1)
        end = date_cls(2026, 3, 15)
        all_dates = []
        d = start
        while d <= end:
            all_dates.append(d)
            d += timedelta(days=1)
        if days and days < len(all_dates):
            return all_dates[-days:]
        return all_dates

    def get_active_countries(self):
        try:
            rows = self.db.execute(
                "SELECT DISTINCT country, city FROM measurements_by_location"
            )
            if rows:
                return len(set(r.country for r in rows if r.country and r.country != 'Unknown'))
            return 0
        except Exception as e:
            logger.error(f"Error getting active countries: {e}")
            return 0

    def get_total_readings(self):
        """Sum measurement_count from parameter_analysis to avoid full-table COUNT(*) timeout."""
        try:
            dates = self._recent_dates(days=None)
            total = 0
            for param in PARAMETERS:
                for d in dates:
                    rows = self.db.execute(
                        "SELECT measurement_count FROM parameter_analysis "
                        "WHERE parameter = %s AND measurement_date = %s",
                        [param, d]
                    )
                    if rows:
                        for r in rows:
                            total += (r.measurement_count or 0)
            return total
        except Exception as e:
            logger.error(f"Error getting total count: {e}")
            return 0

    def get_unhealthy_by_category(self):
        try:
            dates = self._recent_dates()
            result = {}
            for cat in UNHEALTHY_CATEGORIES:
                total = 0
                for d in dates:
                    rows = self.db.execute(
                        "SELECT COUNT(*) as cnt FROM unhealthy_readings "
                        "WHERE measurement_date = %s AND aqi_category = %s",
                        [d, cat]
                    )
                    if rows:
                        total += rows.one().cnt
                if total > 0:
                    result[cat] = total
            return result
        except Exception as e:
            logger.error(f"Error getting unhealthy readings: {e}")
            return {}

    def get_parameter_distribution(self):
        try:
            dates = self._recent_dates()
            data = []
            for param in PARAMETERS:
                for d in dates:
                    rows = self.db.execute(
                        "SELECT aqi_category, measurement_count, avg_value "
                        "FROM parameter_analysis WHERE parameter = %s AND measurement_date = %s",
                        [param, d]
                    )
                    if rows:
                        for r in rows:
                            data.append({
                                'parameter': param,
                                'aqi_category': r.aqi_category,
                                'count': r.measurement_count,
                                'avg_value': r.avg_value
                            })
            if not data:
                return pd.DataFrame()
            df = pd.DataFrame(data)
            return df.groupby(['parameter', 'aqi_category']).agg(
                count=('count', 'sum'), avg_value=('avg_value', 'mean')
            ).reset_index()
        except Exception as e:
            logger.error(f"Error getting parameter distribution: {e}")
            return pd.DataFrame()

    def get_top_unhealthy_locations(self, limit=15):
        try:
            dates = self._recent_dates()
            data = []
            for cat in UNHEALTHY_CATEGORIES:
                for d in dates:
                    rows = self.db.execute(
                        "SELECT location_name, country, city, parameter, value "
                        "FROM unhealthy_readings WHERE measurement_date = %s "
                        "AND aqi_category = %s LIMIT 500",
                        [d, cat]
                    )
                    if rows:
                        for r in rows:
                            loc = r.location_name or ''
                            ctry = r.country or ''
                            cty = r.city or ''
                            if loc == 'Unknown' or ctry == 'Unknown':
                                continue
                            data.append({
                                'location': loc,
                                'country': ctry,
                                'city': cty,
                                'category': cat
                            })
            if not data:
                return pd.DataFrame()
            df = pd.DataFrame(data)
            counts = df.groupby(['country', 'city', 'location']).size().reset_index(name='count')
            return counts.nlargest(limit, 'count')
        except Exception as e:
            logger.error(f"Error getting top locations: {e}")
            return pd.DataFrame()

    def get_pollutant_trends(self):
        try:
            dates = self._recent_dates(30)
            data = []
            for param in PARAMETERS:
                for d in dates:
                    rows = self.db.execute(
                        "SELECT avg_value, measurement_count FROM parameter_analysis "
                        "WHERE parameter = %s AND measurement_date = %s",
                        [param, d]
                    )
                    if rows:
                        vals = [(r.avg_value, r.measurement_count) for r in rows if r.avg_value is not None]
                        if vals:
                            total_cnt = sum(v[1] for v in vals)
                            if total_cnt > 0:
                                w_avg = sum(v[0] * v[1] for v in vals) / total_cnt
                                data.append({
                                    'date': d.isoformat(), 'parameter': param,
                                    'avg_value': round(w_avg, 2), 'readings': total_cnt
                                })
            return pd.DataFrame(data) if data else pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting trends: {e}")
            return pd.DataFrame()

    def get_hourly_patterns(self):
        try:
            dates = self._recent_dates()
            data = []
            for param in PARAMETERS:
                for d in dates:
                    rows = self.db.execute(
                        "SELECT measurement_hour, avg_value, measurement_count "
                        "FROM parameter_analysis WHERE parameter = %s AND measurement_date = %s",
                        [param, d]
                    )
                    if rows:
                        for r in rows:
                            if r.measurement_hour is not None and r.avg_value is not None:
                                data.append({
                                    'parameter': param, 'hour': r.measurement_hour,
                                    'avg_value': r.avg_value, 'count': r.measurement_count
                                })
            if not data:
                return pd.DataFrame()
            df = pd.DataFrame(data)
            return df.groupby(['parameter', 'hour']).agg(avg_value=('avg_value', 'mean')).reset_index()
        except Exception as e:
            logger.error(f"Error getting hourly patterns: {e}")
            return pd.DataFrame()

    def get_country_comparison(self):
        try:
            dates = self._recent_dates()
            data = []
            for param in ['pm25', 'pm10']:
                for d in dates:
                    rows = self.db.execute(
                        "SELECT country, avg_value, measurement_count "
                        "FROM parameter_analysis WHERE parameter = %s AND measurement_date = %s",
                        [param, d]
                    )
                    if rows:
                        for r in rows:
                            if r.country and r.country != 'Unknown':
                                data.append({
                                    'country': r.country, 'parameter': param,
                                    'avg_value': r.avg_value, 'count': r.measurement_count
                                })
            if not data:
                return pd.DataFrame()
            df = pd.DataFrame(data)
            return df.groupby(['country', 'parameter']).agg(
                avg_value=('avg_value', 'mean'), total_readings=('count', 'sum')
            ).reset_index().sort_values('avg_value', ascending=False)
        except Exception as e:
            logger.error(f"Error getting country comparison: {e}")
            return pd.DataFrame()

    def get_recent_alerts(self, limit=20):
        try:
            dates = self._recent_dates()
            data = []
            for d in dates[-3:]:
                for cat in ['Hazardous', 'Very Unhealthy', 'Unhealthy']:
                    rows = self.db.execute(
                        "SELECT measurement_utc, location_name, country, city, "
                        "parameter, value, aqi_category, severity_level "
                        "FROM unhealthy_readings WHERE measurement_date = %s "
                        "AND aqi_category = %s LIMIT %s",
                        [d, cat, limit]
                    )
                    if rows:
                        for r in rows:
                            loc = r.location_name or ''
                            ctry = r.country or ''
                            if loc == 'Unknown' or ctry == 'Unknown':
                                continue
                            data.append({
                                'Time': str(r.measurement_utc)[:19],
                                'Location': loc,
                                'Country': ctry,
                                'Pollutant': r.parameter,
                                'Value': r.value,
                                'AQI Category': r.aqi_category,
                                'Severity': r.severity_level
                            })
                    if len(data) >= limit:
                        break
                if len(data) >= limit:
                    break
            return pd.DataFrame(data[:limit]) if data else pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting alerts: {e}")
            return pd.DataFrame()


# ── Dash App ──────────────────────────────────────────────────────────────────
app = dash.Dash(__name__, external_stylesheets=[dbc.themes.DARKLY])
app.title = "Air Quality Analytics Dashboard"
data_provider = DashboardDataProvider()

app.layout = dbc.Container([
    # Header
    dbc.Row([dbc.Col([
        html.H1("Air Quality Analytics Dashboard", className="text-center mb-2 mt-3"),
        html.P("Real-time monitoring of global air quality data",
               className="text-center text-muted mb-4")
    ])]),

    # Summary cards
    dbc.Row([
        dbc.Col(dbc.Card([dbc.CardBody([
            html.H6("Countries Monitored", className="text-muted"),
            html.H2(id="countries-count", className="text-info")
        ])]), width=3),
        dbc.Col(dbc.Card([dbc.CardBody([
            html.H6("Total Readings", className="text-muted"),
            html.H2(id="total-count", className="text-success")
        ])]), width=3),
        dbc.Col(dbc.Card([dbc.CardBody([
            html.H6("Unhealthy Readings (30d)", className="text-muted"),
            html.H2(id="unhealthy-count", className="text-warning")
        ])]), width=3),
        dbc.Col(dbc.Card([dbc.CardBody([
            html.H6("Critical Alerts", className="text-muted"),
            html.H2(id="critical-count", className="text-danger")
        ])]), width=3),
    ], className="mb-4"),

    # Row 2: AQI pie + Parameter bars
    dbc.Row([
        dbc.Col(dcc.Graph(id="aqi-distribution"), width=5),
        dbc.Col(dcc.Graph(id="parameter-distribution"), width=7),
    ], className="mb-4"),

    # Row 3: Pollutant trends
    dbc.Row([dbc.Col(dcc.Graph(id="pollutant-trends"))], className="mb-4"),

    # Row 4: Top locations + Hourly heatmap
    dbc.Row([
        dbc.Col(dcc.Graph(id="top-locations"), width=6),
        dbc.Col(dcc.Graph(id="hourly-patterns"), width=6),
    ], className="mb-4"),

    # Row 5: Country comparison
    dbc.Row([dbc.Col(dcc.Graph(id="country-comparison"))], className="mb-4"),

    # Row 6: Recent alerts table
    dbc.Row([dbc.Col([
        html.H4("Recent Unhealthy Readings", className="mb-3"),
        html.Div(id="alerts-table")
    ])], className="mb-4"),

    # Footer
    dbc.Row([dbc.Col([html.Hr(), html.P(id="last-update", className="text-center text-muted")])]),

    dcc.Interval(id='interval-component', interval=60*1000, n_intervals=0)
], fluid=True)


# ── Callbacks ─────────────────────────────────────────────────────────────────
@callback(
    [Output('countries-count', 'children'),
     Output('total-count', 'children'),
     Output('unhealthy-count', 'children'),
     Output('critical-count', 'children'),
     Output('last-update', 'children')],
    Input('interval-component', 'n_intervals')
)
def update_cards(n):
    try:
        countries = data_provider.get_active_countries()
        total = data_provider.get_total_readings()
        unhealthy = data_provider.get_unhealthy_by_category()
        total_u = sum(unhealthy.values())
        critical = unhealthy.get('Hazardous', 0) + unhealthy.get('Very Unhealthy', 0)
        return (
            countries, f"{total:,}", f"{total_u:,}", f"{critical:,}",
            f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        )
    except Exception as e:
        logger.error(f"Error updating cards: {e}")
        return "–", "–", "–", "–", "Error"


@callback(Output('aqi-distribution', 'figure'), Input('interval-component', 'n_intervals'))
def update_aqi(n):
    try:
        data = data_provider.get_unhealthy_by_category()
        if not data:
            return go.Figure().update_layout(title="AQI Distribution (No Data)", template="plotly_dark")
        fig = go.Figure(data=[go.Pie(
            labels=list(data.keys()), values=list(data.values()), hole=0.4,
            marker=dict(colors=[AQI_COLORS.get(k, '#999') for k in data.keys()])
        )])
        fig.update_layout(title="Unhealthy Readings by AQI Category (30 days)",
                          template="plotly_dark", height=400)
        return fig
    except Exception:
        return go.Figure()


@callback(Output('parameter-distribution', 'figure'), Input('interval-component', 'n_intervals'))
def update_params(n):
    try:
        df = data_provider.get_parameter_distribution()
        if df.empty:
            return go.Figure().update_layout(title="Parameter Distribution (No Data)", template="plotly_dark")
        fig = px.bar(df, x='parameter', y='count', color='aqi_category', barmode='group',
                     title="Readings by Pollutant & AQI Category",
                     labels={'count': 'Readings', 'parameter': 'Pollutant'},
                     color_discrete_map=AQI_COLORS)
        fig.update_layout(template="plotly_dark", height=400)
        return fig
    except Exception:
        return go.Figure()


@callback(Output('pollutant-trends', 'figure'), Input('interval-component', 'n_intervals'))
def update_trends(n):
    try:
        df = data_provider.get_pollutant_trends()
        if df.empty:
            return go.Figure().update_layout(title="Trends (No Data)", template="plotly_dark")
        fig = px.line(df, x='date', y='avg_value', color='parameter', markers=True,
                      title="Pollutant Concentration Trends (Rolling 30 days)",
                      labels={'avg_value': 'Average Value', 'date': 'Date'})
        fig.update_layout(template="plotly_dark", height=400)
        return fig
    except Exception:
        return go.Figure()


@callback(Output('top-locations', 'figure'), Input('interval-component', 'n_intervals'))
def update_top(n):
    try:
        df = data_provider.get_top_unhealthy_locations()
        if df.empty:
            return go.Figure().update_layout(title="Top Locations (No Data)", template="plotly_dark")
        df['label'] = df['country'] + ' – ' + df['location']
        fig = px.bar(df.sort_values('count'), x='count', y='label', orientation='h',
                     title="Top 15 Most Polluted Locations (30 days)",
                     labels={'count': 'Unhealthy Readings', 'label': 'Location'},
                     color='count', color_continuous_scale='Reds')
        fig.update_layout(template="plotly_dark", height=500, showlegend=False)
        return fig
    except Exception:
        return go.Figure()


@callback(Output('hourly-patterns', 'figure'), Input('interval-component', 'n_intervals'))
def update_hourly(n):
    try:
        df = data_provider.get_hourly_patterns()
        if df.empty:
            return go.Figure().update_layout(title="Hourly Patterns (No Data)", template="plotly_dark")
        pivot = df.pivot_table(values='avg_value', index='parameter', columns='hour', aggfunc='mean')
        fig = go.Figure(data=go.Heatmap(
            z=pivot.values,
            x=[f"{h:02d}:00" for h in pivot.columns],
            y=pivot.index, colorscale='YlOrRd', colorbar_title='Avg Value'
        ))
        fig.update_layout(title="Hourly Pollution Patterns (30 days)", template="plotly_dark",
                          height=500, xaxis_title="Hour of Day", yaxis_title="Pollutant")
        return fig
    except Exception:
        return go.Figure()


@callback(Output('country-comparison', 'figure'), Input('interval-component', 'n_intervals'))
def update_countries(n):
    try:
        df = data_provider.get_country_comparison()
        if df.empty:
            return go.Figure().update_layout(title="Country Comparison (No Data)", template="plotly_dark")
        top = df.groupby('country')['total_readings'].sum().nlargest(20).index
        df_top = df[df['country'].isin(top)]
        fig = px.bar(df_top, x='country', y='avg_value', color='parameter', barmode='group',
                     title="Top 20 Countries – PM2.5 & PM10 Levels",
                     labels={'avg_value': 'Avg Concentration', 'country': 'Country'})
        fig.update_layout(template="plotly_dark", height=400, xaxis_tickangle=-45)
        return fig
    except Exception:
        return go.Figure()


@callback(Output('alerts-table', 'children'), Input('interval-component', 'n_intervals'))
def update_alerts(n):
    try:
        df = data_provider.get_recent_alerts()
        if df.empty:
            return html.P("No recent unhealthy readings", className="text-muted")
        return dbc.Table.from_dataframe(
            df, striped=True, bordered=True, hover=True, dark=True, responsive=True, size='sm'
        )
    except Exception:
        return html.P("Error loading data")


if __name__ == "__main__":
    app.run(host=config.DASHBOARD_HOST, port=config.DASHBOARD_PORT, debug=config.DASHBOARD_DEBUG)
