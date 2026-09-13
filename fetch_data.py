"""
=============================================================================
  India AQI — Live Data Fetcher (Open-Meteo Air Quality API)
=============================================================================
  Fetches REAL air quality data for 50 Indian cities from the Open-Meteo
  Air Quality API. No API key needed. Free for non-commercial use.

  API: https://open-meteo.com/en/docs/air-quality-api
  Data: Hourly PM2.5, PM10, NO₂, SO₂, O₃, CO + European AQI
  History: Up to 92 days of past data per request

  Each run fetches fresh data — the dashboard always shows the latest.

  Output:
    data/raw/aqi_readings.csv   — All readings (~100K+ rows)
    data/raw/stations.csv       — City/station metadata

  Usage:
    python3 fetch_data.py           # fetch last 90 days (default)
    python3 fetch_data.py 30        # fetch last 30 days
    python3 etl_pipeline.py         # run ETL on fetched data
    python3 -m http.server 8080     # view dashboard
=============================================================================
"""

import csv
import json
import os
import sys
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone

# ─────────────────────────────────────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────────────────────────────────────
from datetime import date, timedelta

PAST_DAYS = int(sys.argv[1]) if len(sys.argv) > 1 else 365
END_DATE = date.today()
START_DATE = END_DATE - timedelta(days=PAST_DAYS)
# ERA5 archive lags real time by a few days; cap the weather range to avoid 400s
WEATHER_END_DATE = END_DATE - timedelta(days=5)
API_BASE = "https://air-quality-api.open-meteo.com/v1/air-quality"
ARCHIVE_BASE = "https://archive-api.open-meteo.com/v1/archive"  # ERA5 historical weather
HOURLY_PARAMS = "pm2_5,pm10,nitrogen_dioxide,sulphur_dioxide,ozone,carbon_monoxide,european_aqi"

os.makedirs("data/raw", exist_ok=True)

# ─────────────────────────────────────────────────────────────────────────────
# 50 Indian cities with coordinates
# ─────────────────────────────────────────────────────────────────────────────
CITIES = [
    ("Delhi", "Delhi", 28.6139, 77.2090),
    ("Mumbai", "Maharashtra", 19.0760, 72.8777),
    ("Bengaluru", "Karnataka", 12.9716, 77.5946),
    ("Chennai", "Tamil Nadu", 13.0827, 80.2707),
    ("Kolkata", "West Bengal", 22.5726, 88.3639),
    ("Hyderabad", "Telangana", 17.3850, 78.4867),
    ("Pune", "Maharashtra", 18.5204, 73.8567),
    ("Ahmedabad", "Gujarat", 23.0225, 72.5714),
    ("Jaipur", "Rajasthan", 26.9124, 75.7873),
    ("Lucknow", "Uttar Pradesh", 26.8467, 80.9462),
    ("Kanpur", "Uttar Pradesh", 26.4499, 80.3319),
    ("Patna", "Bihar", 25.6093, 85.1376),
    ("Varanasi", "Uttar Pradesh", 25.3176, 82.9739),
    ("Guwahati", "Assam", 26.1445, 91.7362),
    ("Chandigarh", "Chandigarh", 30.7333, 76.7794),
    ("Bhopal", "Madhya Pradesh", 23.2599, 77.4126),
    ("Indore", "Madhya Pradesh", 22.7196, 75.8577),
    ("Nagpur", "Maharashtra", 21.1458, 79.0882),
    ("Visakhapatnam", "Andhra Pradesh", 17.6868, 83.2185),
    ("Coimbatore", "Tamil Nadu", 11.0168, 76.9558),
    ("Thiruvananthapuram", "Kerala", 8.5241, 76.9366),
    ("Kochi", "Kerala", 9.9312, 76.2673),
    ("Gurgaon", "Haryana", 28.4595, 77.0266),
    ("Noida", "Uttar Pradesh", 28.5355, 77.3910),
    ("Faridabad", "Haryana", 28.4089, 77.3178),
    ("Ghaziabad", "Uttar Pradesh", 28.6692, 77.4538),
    ("Agra", "Uttar Pradesh", 27.1767, 78.0081),
    ("Jodhpur", "Rajasthan", 26.2389, 73.0243),
    ("Raipur", "Chhattisgarh", 21.2514, 81.6296),
    ("Ranchi", "Jharkhand", 23.3441, 85.3096),
    ("Dehradun", "Uttarakhand", 30.3165, 78.0322),
    ("Shimla", "Himachal Pradesh", 31.1048, 77.1734),
    ("Mysuru", "Karnataka", 12.2958, 76.6394),
    ("Amritsar", "Punjab", 31.6340, 74.8723),
    ("Ludhiana", "Punjab", 30.9010, 75.8573),
    ("Surat", "Gujarat", 21.1702, 72.8311),
    ("Vadodara", "Gujarat", 22.3072, 73.1812),
    ("Rajkot", "Gujarat", 22.3039, 70.8022),
    ("Nashik", "Maharashtra", 19.9975, 73.7898),
    ("Aurangabad", "Maharashtra", 19.8762, 75.3433),
    ("Jalandhar", "Punjab", 31.3260, 75.5762),
    ("Muzaffarpur", "Bihar", 26.1209, 85.3647),
    ("Gaya", "Bihar", 24.7955, 84.9994),
    ("Siliguri", "West Bengal", 26.7271, 88.3953),
    ("Howrah", "West Bengal", 22.5958, 88.2636),
    ("Tiruchirappalli", "Tamil Nadu", 10.7905, 78.7047),
    ("Madurai", "Tamil Nadu", 9.9252, 78.1198),
    ("Mangaluru", "Karnataka", 12.9141, 74.8560),
    ("Hubli", "Karnataka", 15.3647, 75.1240),
    ("Warangal", "Telangana", 17.9784, 79.5941),
]


# ─────────────────────────────────────────────────────────────────────────────
# CPCB National AQI sub-index breakpoints
#   (concentration_low, concentration_high, index_low, index_high)
#   AQI = max of available pollutant sub-indices (CPCB methodology)
# ─────────────────────────────────────────────────────────────────────────────
BREAKPOINTS = {
    # PM2.5 & PM10 in µg/m³
    "pm25": [(0, 30, 0, 50), (30, 60, 51, 100), (60, 90, 101, 200),
             (90, 120, 201, 300), (120, 250, 301, 400), (250, 500, 401, 500)],
    "pm10": [(0, 50, 0, 50), (50, 100, 51, 100), (100, 250, 101, 200),
             (250, 350, 201, 300), (350, 430, 301, 400), (430, 600, 401, 500)],
    # NO2 & SO2 in µg/m³
    "no2":  [(0, 40, 0, 50), (40, 80, 51, 100), (80, 180, 101, 200),
             (180, 280, 201, 300), (280, 400, 301, 400), (400, 1000, 401, 500)],
    "so2":  [(0, 40, 0, 50), (40, 80, 51, 100), (80, 380, 101, 200),
             (380, 800, 201, 300), (800, 1600, 301, 400), (1600, 2620, 401, 500)],
    # O3 in µg/m³
    "o3":   [(0, 50, 0, 50), (50, 100, 51, 100), (100, 168, 101, 200),
             (168, 208, 201, 300), (208, 748, 301, 400), (748, 1000, 401, 500)],
    # CO in mg/m³
    "co":   [(0, 1.0, 0, 50), (1.0, 2.0, 51, 100), (2.0, 10, 101, 200),
             (10, 17, 201, 300), (17, 34, 301, 400), (34, 50, 401, 500)],
}


def sub_index(pollutant, conc):
    """Linear-interpolate a pollutant concentration into its CPCB sub-index."""
    if conc is None:
        return None
    for c_lo, c_hi, i_lo, i_hi in BREAKPOINTS[pollutant]:
        if c_lo <= conc <= c_hi:
            return round((i_hi - i_lo) / (c_hi - c_lo) * (conc - c_lo) + i_lo)
    # Above the top breakpoint → cap at 500
    return 500


def compute_aqi(pm25, pm10, no2, so2, co, o3):
    """CPCB National AQI = max of available pollutant sub-indices."""
    subs = [
        sub_index("pm25", pm25), sub_index("pm10", pm10),
        sub_index("no2", no2), sub_index("so2", so2),
        sub_index("co", co), sub_index("o3", o3),
    ]
    subs = [s for s in subs if s is not None]
    return max(subs) if subs else None


def aqi_category(aqi):
    if aqi <= 50: return "Good"
    if aqi <= 100: return "Satisfactory"
    if aqi <= 200: return "Moderate"
    if aqi <= 300: return "Poor"
    if aqi <= 400: return "Very Poor"
    return "Severe"


def http_get_json(url, retries=2):
    """GET a URL and parse JSON, with a small retry on transient failures."""
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "india-aqi-pipeline/1.0"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError) as e:
            if attempt < retries:
                time.sleep(2 * (attempt + 1))
                continue
            raise


def fetch_air_quality(lat, lon):
    url = (f"{API_BASE}?latitude={lat}&longitude={lon}"
           f"&hourly={HOURLY_PARAMS}"
           f"&start_date={START_DATE}&end_date={END_DATE}&timezone=auto")
    return http_get_json(url)


def fetch_weather(lat, lon):
    # ERA5 archive for historical weather (supports multi-year ranges)
    url = (f"{ARCHIVE_BASE}?latitude={lat}&longitude={lon}"
           "&hourly=temperature_2m,relative_humidity_2m,wind_speed_10m"
           f"&start_date={START_DATE}&end_date={WEATHER_END_DATE}&timezone=auto")
    return http_get_json(url)


def to_ts(iso):
    """Open-Meteo 'YYYY-MM-DDTHH:MM' → 'YYYY-MM-DD HH:MM:SS'."""
    return iso.replace("T", " ") + ":00"


# ─────────────────────────────────────────────────────────────────────────────
# MAIN — fetch, transform to CPCB AQI, write CSVs
# ─────────────────────────────────────────────────────────────────────────────
READINGS_CSV = "data/raw/aqi_readings.csv"
STATIONS_CSV = "data/raw/stations.csv"

reading_fields = [
    "timestamp", "station_id", "city", "state",
    "pm25", "pm10", "no2", "so2", "co", "o3",
    "aqi", "aqi_category", "temperature", "humidity", "wind_speed",
]
station_fields = [
    "station_id", "station_name", "city", "state",
    "latitude", "longitude", "station_type", "area_type",
]

print("=" * 70)
print(f"  India AQI — Live Fetch (Open-Meteo) | {START_DATE} → {END_DATE} ({PAST_DAYS} days)")
print("=" * 70)

stations = []
row_count = 0
failed = []

with open(READINGS_CSV, "w", newline="") as rf, open(STATIONS_CSV, "w", newline="") as sf:
    rw = csv.DictWriter(rf, fieldnames=reading_fields)
    sw = csv.DictWriter(sf, fieldnames=station_fields)
    rw.writeheader()
    sw.writeheader()

    for i, (city, state, lat, lon) in enumerate(CITIES, start=1):
        station_id = f"OM-{i:04d}"
        try:
            aq = fetch_air_quality(lat, lon)
            wx = fetch_weather(lat, lon)
        except Exception as e:
            print(f"  ⚠️  {city}: fetch failed ({e}) — skipping")
            failed.append(city)
            time.sleep(1)
            continue

        # Register the station (one Open-Meteo grid point per city)
        sw.writerow({
            "station_id": station_id, "station_name": f"{city} AQ Station",
            "city": city, "state": state, "latitude": lat, "longitude": lon,
            "station_type": "Continuous", "area_type": "Urban",
        })
        stations.append(station_id)

        h = aq.get("hourly", {})
        times = h.get("time", [])

        # Build weather lookup keyed by timestamp
        wh = wx.get("hourly", {})
        wtime = wh.get("time", [])
        wtemp = wh.get("temperature_2m", [])
        whum = wh.get("relative_humidity_2m", [])
        wwind = wh.get("wind_speed_10m", [])
        weather = {t: (wtemp[j] if j < len(wtemp) else None,
                       whum[j] if j < len(whum) else None,
                       wwind[j] if j < len(wwind) else None)
                   for j, t in enumerate(wtime)}

        pm25s = h.get("pm2_5", [])
        pm10s = h.get("pm10", [])
        no2s = h.get("nitrogen_dioxide", [])
        so2s = h.get("sulphur_dioxide", [])
        o3s = h.get("ozone", [])
        cos = h.get("carbon_monoxide", [])  # µg/m³

        city_rows = 0
        for j, t in enumerate(times):
            pm25 = pm25s[j] if j < len(pm25s) else None
            pm10 = pm10s[j] if j < len(pm10s) else None
            no2 = no2s[j] if j < len(no2s) else None
            so2 = so2s[j] if j < len(so2s) else None
            o3 = o3s[j] if j < len(o3s) else None
            co_ugm3 = cos[j] if j < len(cos) else None
            co = round(co_ugm3 / 1000.0, 3) if co_ugm3 is not None else None  # → mg/m³

            aqi = compute_aqi(pm25, pm10, no2, so2, co, o3)
            if aqi is None:
                continue  # no pollutant data this hour → skip

            temp, hum, wind = weather.get(t, (None, None, None))
            rw.writerow({
                "timestamp": to_ts(t), "station_id": station_id,
                "city": city, "state": state,
                "pm25": round(pm25, 1) if pm25 is not None else 0,
                "pm10": round(pm10, 1) if pm10 is not None else 0,
                "no2": round(no2, 1) if no2 is not None else 0,
                "so2": round(so2, 1) if so2 is not None else 0,
                "co": co if co is not None else 0,
                "o3": round(o3, 1) if o3 is not None else 0,
                "aqi": aqi, "aqi_category": aqi_category(aqi),
                "temperature": round(temp, 1) if temp is not None else 0,
                "humidity": round(hum, 1) if hum is not None else 0,
                "wind_speed": round(wind, 1) if wind is not None else 0,
            })
            city_rows += 1
            row_count += 1

        print(f"  ✅ [{i:>2}/{len(CITIES)}] {city:<20} {city_rows:>5} readings")
        time.sleep(0.5)  # be polite to the free API

size_mb = os.path.getsize(READINGS_CSV) / (1024 * 1024)
print("\n" + "=" * 70)
print(f"  ✅ Fetched {row_count:,} readings across {len(stations)} cities → {READINGS_CSV} ({size_mb:.1f} MB)")
if failed:
    print(f"  ⚠️  {len(failed)} cities failed: {', '.join(failed)}")
print(f"  Next: python3 etl_pipeline.py")
print("=" * 70)
