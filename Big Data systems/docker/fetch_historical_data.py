#!/usr/bin/env python3
"""
Historical Data Fetcher for Air Quality Analytics
Fetches real Feb–March 2026 data from OpenAQ v3 API with data cleaning,
then writes directly to Cassandra.  Target: 3 M+ records.

Usage:
    python3 fetch_historical_data.py [--target 3000000] [--workers 8]
"""

import argparse
import logging
import math
import re
import sys
import time
import unicodedata
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone, date
from threading import Lock, Semaphore

import requests
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.policies import DCAwareRoundRobinPolicy
from cassandra.query import ConsistencyLevel

# ── Configuration ────────────────────────────────────────────────────────────
API_BASE = "https://api.openaq.org/v3"
API_KEY = "3e053c2bbfd33042f532e6141714d40104f645b0be65479365cafafb34cf210d"
HEADERS = {"X-API-Key": API_KEY}

DATE_FROM = "2026-02-01T00:00:00Z"
DATE_TO = "2026-03-15T00:00:00Z"

PARAM_IDS = {1: "pm10", 2: "pm25", 3: "o3", 4: "co", 5: "no2", 6: "so2"}
PARAM_UNITS = {
    "pm10": "µg/m³", "pm25": "µg/m³", "o3": "ppb",
    "co": "ppm", "no2": "ppb", "so2": "ppb",
}

# AQI classification thresholds
AQI_RANGES = {
    "pm25": [(0, 15, "Good"), (15, 35, "Moderate"),
             (35, 75, "Unhealthy for Sensitive Groups"),
             (75, 115, "Unhealthy"), (115, 150, "Very Unhealthy"),
             (150, 1e9, "Hazardous")],
    "pm10": [(0, 25, "Good"), (25, 50, "Moderate"),
             (50, 90, "Unhealthy for Sensitive Groups"),
             (90, 180, "Unhealthy"), (180, 280, "Very Unhealthy"),
             (280, 1e9, "Hazardous")],
    "o3":   [(0, 60, "Good"), (60, 75, "Moderate"),
             (75, 185, "Unhealthy for Sensitive Groups"),
             (185, 304, "Unhealthy"), (304, 404, "Very Unhealthy"),
             (404, 1e9, "Hazardous")],
    "co":   [(0, 4.4, "Good"), (4.4, 9.4, "Moderate"),
             (9.4, 12.4, "Unhealthy for Sensitive Groups"),
             (12.4, 15.4, "Unhealthy"), (15.4, 30.4, "Very Unhealthy"),
             (30.4, 1e9, "Hazardous")],
    "no2":  [(0, 50, "Good"), (50, 100, "Moderate"),
             (100, 360, "Unhealthy for Sensitive Groups"),
             (360, 650, "Unhealthy"), (650, 1200, "Very Unhealthy"),
             (1200, 1e9, "Hazardous")],
    "so2":  [(0, 35, "Good"), (35, 75, "Moderate"),
             (75, 185, "Unhealthy for Sensitive Groups"),
             (185, 304, "Unhealthy"), (304, 604, "Very Unhealthy"),
             (604, 1e9, "Hazardous")],
}

SEVERITY_MAP = {
    "Hazardous": "Critical", "Very Unhealthy": "High",
    "Unhealthy": "Medium", "Unhealthy for Sensitive Groups": "Low",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("fetcher")


# ── Data-cleaning helpers ────────────────────────────────────────────────────

_INVALID_CHARS = re.compile(
    r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f"        # C0 controls (keep \t\n\r)
    r"\ufeff\ufffe\uffff"                        # BOM / nonchars
    r"\ud800-\udfff"                             # surrogates
    r"]"
)

def clean_string(s):
    """Remove invalid / non-printable characters; normalise Unicode; strip."""
    if not s or not isinstance(s, str):
        return s or ""
    s = unicodedata.normalize("NFC", s)          # canonical decomposition
    s = _INVALID_CHARS.sub("", s)                # drop control chars
    s = s.strip()
    return s if s else "Unknown"


def is_valid_coordinate(lat, lon):
    if lat is None or lon is None:
        return False
    return -90 <= lat <= 90 and -180 <= lon <= 180


def clamp_value(param, val):
    """Reject clearly impossible values (negative concentrations, etc.)."""
    if val is None or math.isnan(val) or math.isinf(val):
        return None
    if val < 0:
        return None                              # concentrations can't be negative
    # Parameter-specific max sanity check
    maxes = {"pm25": 2000, "pm10": 3000, "o3": 1000,
             "co": 200, "no2": 4000, "so2": 3000}
    if val > maxes.get(param, 1e6):
        return None
    return round(val, 2)


def classify_aqi(param, val):
    for lo, hi, cat in AQI_RANGES.get(param, AQI_RANGES["pm25"]):
        if lo <= val < hi:
            return cat
    return "Hazardous"


# ── API helpers ──────────────────────────────────────────────────────────────

class RateLimiter:
    """Token-bucket rate limiter (thread-safe)."""
    def __init__(self, rps):
        self._sem = Semaphore(rps)
        self._rps = rps
        self._lock = Lock()

    def acquire(self):
        self._sem.acquire()
        import threading
        threading.Timer(1.0 / self._rps, self._sem.release).start()


_rate = RateLimiter(4)           # 4 requests / second max

_session_local = None
def _get_session():
    global _session_local
    if _session_local is None:
        _session_local = requests.Session()
        _session_local.headers.update(HEADERS)
    return _session_local


def api_get(path, params=None, retries=3):
    s = _get_session()
    for attempt in range(retries):
        _rate.acquire()
        try:
            r = s.get(f"{API_BASE}{path}", params=params, timeout=20)
            if r.status_code == 429:
                wait = int(r.headers.get("Retry-After", 10))
                log.warning(f"Rate-limited, waiting {wait}s …")
                time.sleep(wait)
                continue
            r.raise_for_status()
            return r.json()
        except Exception as e:
            if attempt == retries - 1:
                log.debug(f"API error {path}: {e}")
                return None
            time.sleep(2 ** attempt)
    return None


# ── Phase 1: Discover active sensors ─────────────────────────────────────────

def fetch_all_latest():
    """
    Page through /parameters/{id}/latest for all 6 parameters.
    Returns list of (sensorsId, locationsId, parameter, value, datetime_utc, coords).
    """
    records = []
    for pid, pname in PARAM_IDS.items():
        page = 1
        while True:
            data = api_get(f"/parameters/{pid}/latest",
                           {"limit": 1000, "page": page})
            if not data:
                break
            results = data.get("results", [])
            if not results:
                break
            for r in results:
                dt_info = r.get("datetime", {})
                utc_str = dt_info.get("utc", "")
                coords = r.get("coordinates") or {}
                records.append({
                    "sensorsId": r.get("sensorsId"),
                    "locationsId": r.get("locationsId"),
                    "parameter": pname,
                    "value": r.get("value"),
                    "datetime_utc": utc_str,
                    "lat": coords.get("latitude"),
                    "lon": coords.get("longitude"),
                })
            found_str = str(data.get("meta", {}).get("found", "0"))
            # If we got fewer than 1000, this was the last page
            if len(results) < 1000:
                break
            page += 1
        log.info(f"  {pname}: collected {sum(1 for rr in records if rr['parameter']==pname)} latest readings")
    return records


def filter_active_sensors(latest, date_cutoff="2026-02-01"):
    """Keep only sensors whose latest reading is on or after date_cutoff."""
    active = {}
    for r in latest:
        utc = r["datetime_utc"]
        if utc >= date_cutoff:
            sid = r["sensorsId"]
            if sid not in active:
                active[sid] = r
    log.info(f"Active sensors (latest >= {date_cutoff}): {len(active)}")
    return active


# ── Phase 2: Fetch location details ─────────────────────────────────────────

_loc_cache = {}
_loc_lock = Lock()

def fetch_location(loc_id):
    with _loc_lock:
        if loc_id in _loc_cache:
            return _loc_cache[loc_id]
    data = api_get(f"/locations/{loc_id}")
    info = {"name": "Unknown", "city": "Unknown", "country": "Unknown",
            "lat": 0, "lon": 0}
    if data and data.get("results"):
        loc = data["results"][0]
        info["name"] = clean_string(loc.get("name", "Unknown"))
        info["city"] = clean_string(
            loc.get("locality") or loc.get("city") or "Unknown"
        )
        country = loc.get("country", {})
        info["country"] = clean_string(
            country.get("name") if isinstance(country, dict) else str(country)
        ) or "Unknown"
        coords = loc.get("coordinates") or {}
        info["lat"] = coords.get("latitude", 0)
        info["lon"] = coords.get("longitude", 0)
    with _loc_lock:
        _loc_cache[loc_id] = info
    return info


# ── Phase 3: Fetch hourly sensor data ────────────────────────────────────────

def fetch_sensor_hours(sensor_id, param_name, loc_id):
    """
    Fetch all hourly readings for a sensor in Feb–March 2026.
    Returns list of cleaned measurement dicts.
    """
    rows = []
    page = 1
    while True:
        data = api_get(
            f"/sensors/{sensor_id}/hours",
            {"limit": 1000, "page": page,
             "datetime_from": DATE_FROM, "datetime_to": DATE_TO},
        )
        if not data:
            break
        results = data.get("results", [])
        if not results:
            break

        loc_info = fetch_location(loc_id)

        for r in results:
            period = r.get("period", {})
            dt_from = period.get("datetimeFrom", {})
            utc_str = dt_from.get("utc", "")
            if not utc_str:
                continue

            raw_val = r.get("value")
            val = clamp_value(param_name, raw_val)
            if val is None:
                continue                        # invalid value — skip

            # Parse datetime
            try:
                dt = datetime.fromisoformat(utc_str.replace("Z", "+00:00"))
            except (ValueError, TypeError):
                continue

            mdate = dt.date()
            mhour = dt.hour

            # Coordinates: prefer from API response, fall back to location
            sensor_coords = r.get("coordinates") or {}
            lat = sensor_coords.get("latitude") or loc_info["lat"]
            lon = sensor_coords.get("longitude") or loc_info["lon"]
            if not is_valid_coordinate(lat, lon):
                lat, lon = 0.0, 0.0

            aqi = classify_aqi(param_name, val)
            unit = PARAM_UNITS.get(param_name, "µg/m³")

            # Skip records with Unknown location or country
            if loc_info["name"] == "Unknown" or loc_info["country"] == "Unknown":
                continue

            rows.append({
                "measurement_id": uuid.uuid4(),
                "location_id": str(loc_id),
                "location_name": loc_info["name"],
                "measurement_utc": dt,
                "measurement_date": mdate,
                "measurement_hour": mhour,
                "parameter": param_name,
                "value": val,
                "unit": unit,
                "aqi_category": aqi,
                "city": loc_info["city"],
                "country": loc_info["country"],
                "latitude": lat,
                "longitude": lon,
                "sensor_type": "ground-level",
                "ingestion_timestamp": datetime.now(timezone.utc),
            })

        if len(results) < 1000:
            break
        page += 1

    return rows


# ── Cassandra writer ─────────────────────────────────────────────────────────

class CassandraWriter:
    def __init__(self):
        self.cluster = Cluster(
            ["localhost"], port=9042, protocol_version=4,
            load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="DC1"),
        )
        self.session = self.cluster.connect("air_quality_analytics")
        self.session.default_consistency_level = ConsistencyLevel.ONE
        self._prepare()

    def _prepare(self):
        self.raw_ps = self.session.prepare(
            "INSERT INTO raw_measurements "
            "(measurement_id,location_id,location_name,measurement_utc,"
            "measurement_date,parameter,value,unit,aqi_category,"
            "city,country,latitude,longitude,sensor_type,ingestion_timestamp) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
        )
        self.loc_ps = self.session.prepare(
            "INSERT INTO measurements_by_location "
            "(country,city,location_id,location_name,measurement_date,"
            "parameter,avg_value,min_value,max_value,measurement_count,last_updated) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)"
        )
        self.par_ps = self.session.prepare(
            "INSERT INTO parameter_analysis "
            "(parameter,measurement_date,country,aqi_category,"
            "measurement_count,avg_value,measurement_hour) "
            "VALUES (?,?,?,?,?,?,?)"
        )
        self.unh_ps = self.session.prepare(
            "INSERT INTO unhealthy_readings "
            "(measurement_date,measurement_utc,location_id,location_name,"
            "country,city,parameter,value,aqi_category,"
            "latitude,longitude,severity_level) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)"
        )
        self.insight_ps = self.session.prepare(
            "INSERT INTO location_insights "
            "(country,city,location_id,location_name,latitude,longitude,"
            "parameters_monitored,active_sensors,last_measurement_time,status) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)"
        )
        for ps in (self.raw_ps, self.loc_ps, self.par_ps, self.unh_ps, self.insight_ps):
            ps.consistency_level = ConsistencyLevel.ONE

    def _exec(self, ps, args, conc=150):
        if not args:
            return 0
        results = execute_concurrent_with_args(
            self.session, ps, args, concurrency=conc
        )
        return sum(1 for ok, _ in results if ok)

    def write_batch(self, measurements):
        """Write a batch of cleaned measurements to all tables."""
        if not measurements:
            return {}

        raw_args = []
        unh_args = []
        loc_agg = {}          # (country,city,lid,lname,date,param) → [values]
        par_agg = defaultdict(lambda: {"s": 0, "c": 0})

        for m in measurements:
            raw_args.append((
                m["measurement_id"], m["location_id"], m["location_name"],
                m["measurement_utc"], m["measurement_date"],
                m["parameter"], m["value"], m["unit"], m["aqi_category"],
                m["city"], m["country"],
                m["latitude"], m["longitude"],
                m["sensor_type"], m["ingestion_timestamp"],
            ))

            key = (m["country"], m["city"], m["location_id"],
                   m["location_name"], m["measurement_date"], m["parameter"])
            loc_agg.setdefault(key, []).append(m["value"])

            pk = (m["parameter"], m["measurement_date"], m["country"],
                  m["aqi_category"], m["measurement_hour"])
            pa = par_agg[pk]
            pa["s"] += m["value"]
            pa["c"] += 1

            if m["aqi_category"] in SEVERITY_MAP:
                unh_args.append((
                    m["measurement_date"], m["measurement_utc"],
                    m["location_id"], m["location_name"],
                    m["country"], m["city"],
                    m["parameter"], m["value"], m["aqi_category"],
                    m["latitude"], m["longitude"],
                    SEVERITY_MAP[m["aqi_category"]],
                ))

        counts = {}
        counts["raw"] = self._exec(self.raw_ps, raw_args)

        la_args = []
        for k, vals in loc_agg.items():
            country, city, lid, lname, mdate, param = k
            la_args.append((
                country, city, lid, lname, mdate, param,
                round(sum(vals) / len(vals), 2),
                round(min(vals), 2), round(max(vals), 2),
                len(vals),
                datetime(mdate.year, mdate.month, mdate.day,
                         23, 59, 59, tzinfo=timezone.utc),
            ))
        counts["loc"] = self._exec(self.loc_ps, la_args)

        pa_args = []
        for (param, mdate, country, cat, hour), ag in par_agg.items():
            pa_args.append((
                param, mdate, country, cat,
                ag["c"], round(ag["s"] / ag["c"], 2), hour,
            ))
        counts["par"] = self._exec(self.par_ps, pa_args)

        counts["unh"] = self._exec(self.unh_ps, unh_args)
        return counts

    def write_insights(self, loc_map):
        """Write location_insights rows."""
        args = []
        now = datetime.now(timezone.utc)
        for lid, info in loc_map.items():
            args.append((
                info["country"], info["city"],
                str(lid), info["name"],
                info.get("lat", 0), info.get("lon", 0),
                list(info.get("params", set())),
                info.get("sensor_count", 1),
                now, "active",
            ))
        return self._exec(self.insight_ps, args)

    def close(self):
        self.cluster.shutdown()


# ── Main orchestrator ────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", type=int, default=3_000_000,
                        help="Target number of raw records")
    parser.add_argument("--workers", type=int, default=5,
                        help="Parallel API fetch threads")
    args = parser.parse_args()

    t0 = time.time()

    # ── Phase 1: Discover active sensors ──
    log.info("Phase 1 · Collecting latest readings from all parameters …")
    latest = fetch_all_latest()
    log.info(f"  Total latest readings collected: {len(latest):,}")

    active = filter_active_sensors(latest, "2026-02-01")
    if not active:
        log.error("No active sensors found for Feb–Mar 2026!")
        sys.exit(1)

    # Build sensor → (param, loc_id) mapping
    sensor_tasks = []
    for sid, info in active.items():
        sensor_tasks.append((sid, info["parameter"], info["locationsId"]))

    # Estimate if we have enough sensors
    est_per_sensor = 1000   # ~42 days × 24 h
    needed = math.ceil(args.target / est_per_sensor)
    if len(sensor_tasks) > needed:
        # Shuffle and take only what we need + some buffer
        import random
        random.shuffle(sensor_tasks)
        sensor_tasks = sensor_tasks[:int(needed * 1.3)]
    log.info(f"  Will fetch hourly data for {len(sensor_tasks):,} sensors "
             f"(target {args.target:,} records)")

    # ── Phase 2: Fetch sensor hourly data ──
    log.info("Phase 2 · Fetching hourly sensor data (Feb 1 → Mar 14, 2026) …")
    writer = CassandraWriter()
    totals = defaultdict(int)
    done = 0
    batch_buf = []
    BATCH_SIZE = 5000

    loc_meta = {}  # for location_insights

    def process_sensor(task):
        sid, param, lid = task
        return fetch_sensor_hours(sid, param, lid)

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(process_sensor, t): t for t in sensor_tasks}
        for future in as_completed(futures):
            sid, param, lid = futures[future]
            try:
                rows = future.result()
            except Exception as e:
                log.debug(f"Sensor {sid} error: {e}")
                continue

            if rows:
                batch_buf.extend(rows)

                # Track location meta
                if lid not in loc_meta and rows:
                    r0 = rows[0]
                    loc_meta[lid] = {
                        "name": r0["location_name"],
                        "city": r0["city"],
                        "country": r0["country"],
                        "lat": r0["latitude"],
                        "lon": r0["longitude"],
                        "params": set(),
                        "sensor_count": 0,
                    }
                if lid in loc_meta:
                    loc_meta[lid]["params"].add(param)
                    loc_meta[lid]["sensor_count"] += 1

            done += 1
            if len(batch_buf) >= BATCH_SIZE:
                counts = writer.write_batch(batch_buf)
                for k, v in counts.items():
                    totals[k] += v
                batch_buf = []

            if done % 50 == 0 or done == len(sensor_tasks):
                elapsed = time.time() - t0
                total_raw = totals["raw"]
                pct = done / len(sensor_tasks) * 100
                rate = total_raw / elapsed if elapsed > 0 else 0
                log.info(
                    f"  Sensors {done:>5}/{len(sensor_tasks)} "
                    f"({pct:5.1f}%)  raw={total_raw:>10,}  "
                    f"loc={totals['loc']:>8,}  par={totals['par']:>8,}  "
                    f"unh={totals['unh']:>8,}  | {rate:,.0f} r/s"
                )

            # Early stop if target reached
            if totals["raw"] >= args.target:
                log.info(f"  Target {args.target:,} reached! Stopping early.")
                pool.shutdown(wait=False, cancel_futures=True)
                break

    # Flush remaining
    if batch_buf:
        counts = writer.write_batch(batch_buf)
        for k, v in counts.items():
            totals[k] += v

    # ── Phase 3: Write location_insights ──
    log.info("Phase 3 · Writing location_insights …")
    ins_count = writer.write_insights(loc_meta)
    writer.close()

    elapsed = time.time() - t0
    total = sum(totals.values()) + ins_count
    log.info("=" * 70)
    log.info("  HISTORICAL DATA LOAD COMPLETE")
    log.info("=" * 70)
    log.info(f"  raw_measurements:         {totals['raw']:>12,}")
    log.info(f"  measurements_by_location: {totals['loc']:>12,}")
    log.info(f"  parameter_analysis:       {totals['par']:>12,}")
    log.info(f"  unhealthy_readings:       {totals['unh']:>12,}")
    log.info(f"  location_insights:        {ins_count:>12,}")
    log.info("=" * 70)
    log.info(f"  TOTAL RECORDS:            {total:>12,}")
    log.info(f"  Locations covered:        {len(loc_meta):>12,}")
    log.info(f"  Data cleaning:")
    log.info(f"    - Removed non-printable/invalid Unicode chars from strings")
    log.info(f"    - Filtered negative & out-of-range pollutant values")
    log.info(f"    - Validated coordinate ranges (lat: -90..90, lon: -180..180)")
    log.info(f"    - Rejected NaN/Inf measurement values")
    log.info(f"    - Normalised Unicode text (NFC form)")
    log.info(f"  Elapsed:                  {elapsed:>12.1f}s")
    if elapsed > 0:
        log.info(f"  Avg rate:                 {total / elapsed:>12,.0f} rows/s")
    log.info("=" * 70)


if __name__ == "__main__":
    main()
