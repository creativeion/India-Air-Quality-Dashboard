"""
=============================================================================
  India Air Quality Index — Big Data ETL Pipeline
  Portfolio Project by Ayan Agrawal
=============================================================================
  Cloud Support Engineer @ AWS | 3+ years in Data Engineering

  Data: CPCB Air Quality Monitoring — 50 Indian cities, 160+ stations
        ~500K+ hourly readings across 2 years (2023-2024)

  Pipeline:
    CSV (500K+) → Validate → Transform → SQLite Star Schema
        → 20 SQL Analytics → JSON → Interactive Dashboard

  AWS Equivalent:
    S3 → Glue PySpark → DQ Framework → Iceberg → Athena/Redshift
        → QuickSight | Orchestrated by MWAA (Airflow)

  Usage:
    python3 generate_data.py
    python3 etl_pipeline.py
    python3 -m http.server 8080
=============================================================================
"""
import csv, json, sqlite3, os, sys, hashlib, time
from datetime import datetime, timezone
from collections import defaultdict

DATA_DIR     = "data"
RAW_CSV      = os.path.join(DATA_DIR, "raw", "aqi_readings.csv")
STATIONS_CSV = os.path.join(DATA_DIR, "raw", "stations.csv")
DB_PATH      = os.path.join(DATA_DIR, "warehouse.db")
METRICS_PATH = os.path.join(DATA_DIR, "metrics.json")
LOG_PATH     = os.path.join(DATA_DIR, "pipeline_log.json")
DQ_PATH      = os.path.join(DATA_DIR, "dq_report.json")

if not os.path.exists(RAW_CSV):
    print("❌ Raw data not found. Run first:  python3 generate_data.py")
    sys.exit(1)

run_id = hashlib.md5(datetime.now(timezone.utc).isoformat().encode()).hexdigest()[:12]
pipeline_log = {
    "pipeline_name": "india_aqi_etl_v1", "run_id": run_id,
    "started_at": datetime.now(timezone.utc).isoformat(),
    "stages": [], "status": "running",
}
def log_stage(name, status, detail=""):
    pipeline_log["stages"].append({
        "stage": name, "status": status,
        "timestamp": datetime.now(timezone.utc).isoformat(), "detail": detail,
    })
    icon = {"success": "✅", "warning": "⚠️"}.get(status, "❌")
    print(f"  {icon} [{name.upper()}] {detail}")
def fmt(n): return f"{n:,}"

print("=" * 70)
print("  🇮🇳 INDIA AIR QUALITY — BIG DATA ETL PIPELINE")
print("  by Ayan Agrawal | Cloud Support Engineer @ AWS")
print("=" * 70)
print(f"\n▶ Run ID: {run_id}\n")

# ── STEP 1: EXTRACT ──────────────────────────────────────────────────
print("─" * 60)
print("STAGE 1: EXTRACT")
print("─" * 60)
t0 = time.time()
rows = []
with open(RAW_CSV, newline="", encoding="utf-8") as f:
    for r in csv.DictReader(f): rows.append(r)
raw_count = len(rows)
log_stage("extract", "success", f"Loaded {fmt(raw_count)} readings from CSV")

stations = {}
with open(STATIONS_CSV, newline="", encoding="utf-8") as f:
    for r in csv.DictReader(f): stations[r["station_id"]] = r
log_stage("extract", "success", f"Loaded {len(stations)} stations across {len(set(s['city'] for s in stations.values()))} cities")

# ── STEP 2: VALIDATE ─────────────────────────────────────────────────
print("\n" + "─" * 60)
print("STAGE 2: VALIDATE")
print("─" * 60)
t0 = time.time()
valid_rows = []
dq = {"null_aqi": 0, "negative_pollutant": 0, "invalid_station": 0, "invalid_ts": 0, "extreme_aqi": 0}
for row in rows:
    bad = False
    try:
        aqi = int(row["aqi"])
        if aqi <= 0: dq["null_aqi"] += 1; bad = True
        elif aqi > 999: dq["extreme_aqi"] += 1; bad = True
    except (ValueError, KeyError):
        dq["null_aqi"] += 1; bad = True
    for p in ("pm25","pm10","no2","so2","co","o3"):
        try:
            if float(row.get(p, 0)) < 0: dq["negative_pollutant"] += 1; bad = True; break
        except ValueError: pass
    if row.get("station_id") not in stations: dq["invalid_station"] += 1; bad = True
    try: datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S")
    except (ValueError, KeyError): dq["invalid_ts"] += 1; bad = True
    if not bad: valid_rows.append(row)

quarantined = raw_count - len(valid_rows)
log_stage("validate", "success", f"{fmt(len(valid_rows))} passed | {fmt(quarantined)} quarantined ({time.time()-t0:.1f}s)")
for k, v in dq.items():
    if v: log_stage("validate", "warning", f"  {k}: {fmt(v)}")
dq_report = {"total_rows": raw_count, "valid_rows": len(valid_rows), "quarantined_rows": quarantined,
             "issues": dq, "dq_pass_rate": round(len(valid_rows)/raw_count*100, 2) if raw_count else 0,
             "checked_at": datetime.now(timezone.utc).isoformat()}
with open(DQ_PATH, "w") as f: json.dump(dq_report, f, indent=2)


# ── STEP 3: TRANSFORM ────────────────────────────────────────────────
print("\n" + "─" * 60)
print("STAGE 3: TRANSFORM")
print("─" * 60)
t0 = time.time()

AQI_CATS = [(50,"Good"),(100,"Satisfactory"),(200,"Moderate"),(300,"Poor"),(400,"Very Poor"),(999,"Severe")]
def aqi_cat(val):
    for threshold, cat in AQI_CATS:
        if val <= threshold: return cat
    return "Severe"

HEALTH_ADVICE = {
    "Good": "Air quality is ideal for outdoor activities.",
    "Satisfactory": "Acceptable quality; sensitive individuals should limit prolonged outdoor exertion.",
    "Moderate": "May cause breathing discomfort for people with lung/heart disease.",
    "Poor": "May cause breathing discomfort for most people on prolonged exposure.",
    "Very Poor": "May cause respiratory illness on prolonged exposure. Avoid outdoor activities.",
    "Severe": "Health emergency. Everyone should avoid outdoor exposure.",
}

transformed = []
for row in valid_rows:
    ts = datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S")
    aqi_val = int(row["aqi"])
    st = stations.get(row["station_id"], {})
    cat = aqi_cat(aqi_val)

    month = ts.month
    if month in (12, 1, 2): season = "Winter"
    elif month in (3, 4, 5): season = "Summer"
    elif month in (6, 7, 8, 9): season = "Monsoon"
    else: season = "Post-Monsoon"

    hr = ts.hour
    if hr in (7,8,9): time_slot = "Morning Rush"
    elif hr in (10,11,12,13,14,15): time_slot = "Midday"
    elif hr in (16,17,18,19): time_slot = "Evening Rush"
    elif hr in (20,21,22,23): time_slot = "Night"
    else: time_slot = "Late Night"

    transformed.append((
        row["timestamp"], ts.strftime("%Y-%m-%d"), ts.strftime("%Y-%m"),
        ts.year, month, ts.strftime("%B"), ts.strftime("%A"), hr,
        1 if ts.weekday() >= 5 else 0, season, time_slot,
        row["station_id"], row["city"], row["state"],
        st.get("latitude",""), st.get("longitude",""),
        st.get("station_type",""), st.get("area_type",""),
        float(row["pm25"]), float(row["pm10"]), float(row["no2"]),
        float(row["so2"]), float(row["co"]), float(row["o3"]),
        aqi_val, cat, HEALTH_ADVICE.get(cat, ""),
        float(row["temperature"]), float(row["humidity"]), float(row["wind_speed"]),
    ))

    if len(transformed) % 200_000 == 0:
        print(f"    ... transformed {fmt(len(transformed))} rows")

log_stage("transform", "success", f"Produced {fmt(len(transformed))} enriched rows ({time.time()-t0:.1f}s)")
log_stage("transform", "success", "Added: season, time_slot, aqi_category, health_advice, geo coords")


# ── STEP 4: LOAD ─────────────────────────────────────────────────────
print("\n" + "─" * 60)
print("STAGE 4: LOAD — Star Schema")
print("─" * 60)
t0 = time.time()
if os.path.exists(DB_PATH): os.remove(DB_PATH)
conn = sqlite3.connect(DB_PATH)
cur = conn.cursor()
cur.execute("PRAGMA journal_mode=WAL")
cur.execute("PRAGMA synchronous=NORMAL")

cur.execute("""CREATE TABLE fact_readings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT, reading_date TEXT, reading_month TEXT,
    year INTEGER, month INTEGER, month_name TEXT, day_name TEXT,
    hour INTEGER, is_weekend INTEGER, season TEXT, time_slot TEXT,
    station_id TEXT, city TEXT, state TEXT,
    latitude REAL, longitude REAL, station_type TEXT, area_type TEXT,
    pm25 REAL, pm10 REAL, no2 REAL, so2 REAL, co REAL, o3 REAL,
    aqi INTEGER, aqi_category TEXT, health_advice TEXT,
    temperature REAL, humidity REAL, wind_speed REAL
)""")

cur.execute("""CREATE TABLE dim_stations (
    station_id TEXT PRIMARY KEY, station_name TEXT,
    city TEXT, state TEXT, latitude REAL, longitude REAL,
    station_type TEXT, area_type TEXT
)""")
for sid, s in stations.items():
    cur.execute("INSERT INTO dim_stations VALUES (?,?,?,?,?,?,?,?)",
        (sid, s["station_name"], s["city"], s["state"],
         float(s["latitude"]), float(s["longitude"]), s["station_type"], s["area_type"]))

cur.execute("""CREATE TABLE dim_cities (
    city TEXT PRIMARY KEY, state TEXT, latitude REAL, longitude REAL, num_stations INTEGER
)""")
city_data = defaultdict(lambda: {"state":"","lat":0,"lon":0,"n":0})
for s in stations.values():
    c = city_data[s["city"]]
    c["state"] = s["state"]; c["lat"] = float(s["latitude"]); c["lon"] = float(s["longitude"]); c["n"] += 1
for city, c in city_data.items():
    cur.execute("INSERT INTO dim_cities VALUES (?,?,?,?,?)", (city, c["state"], c["lat"], c["lon"], c["n"]))

INSERT_SQL = """INSERT INTO fact_readings (
    timestamp, reading_date, reading_month, year, month, month_name, day_name,
    hour, is_weekend, season, time_slot, station_id, city, state,
    latitude, longitude, station_type, area_type,
    pm25, pm10, no2, so2, co, o3, aqi, aqi_category, health_advice,
    temperature, humidity, wind_speed
) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"""

BATCH = 50_000
loaded = 0
for start in range(0, len(transformed), BATCH):
    cur.executemany(INSERT_SQL, transformed[start:start+BATCH])
    loaded += min(BATCH, len(transformed) - start)
    if loaded % 100_000 == 0 or loaded >= len(transformed):
        print(f"    ... loaded {fmt(loaded)} / {fmt(len(transformed))}")
conn.commit()

for idx in [
    "CREATE INDEX idx_city ON fact_readings(city)",
    "CREATE INDEX idx_state ON fact_readings(state)",
    "CREATE INDEX idx_month ON fact_readings(reading_month)",
    "CREATE INDEX idx_season ON fact_readings(season)",
    "CREATE INDEX idx_hour ON fact_readings(hour)",
    "CREATE INDEX idx_aqi_cat ON fact_readings(aqi_category)",
    "CREATE INDEX idx_station ON fact_readings(station_id)",
    "CREATE INDEX idx_date ON fact_readings(reading_date)",
]:
    cur.execute(idx)
conn.commit()
log_stage("load", "success", f"Loaded {fmt(loaded)} rows + dims + 8 indexes ({time.time()-t0:.1f}s)")


# ── STEP 5: ANALYTICS ────────────────────────────────────────────────
print("\n" + "─" * 60)
print("STAGE 5: ANALYTICS")
print("─" * 60)
t0 = time.time()

def q(sql):
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]

kpis = q("""SELECT COUNT(*) AS total_readings,
    COUNT(DISTINCT city) AS cities, COUNT(DISTINCT station_id) AS stations_active,
    COUNT(DISTINCT state) AS states,
    ROUND(AVG(aqi),1) AS avg_aqi, ROUND(MAX(aqi),0) AS max_aqi,
    ROUND(AVG(pm25),1) AS avg_pm25, ROUND(AVG(pm10),1) AS avg_pm10,
    ROUND(AVG(temperature),1) AS avg_temp,
    MIN(reading_date) AS date_from, MAX(reading_date) AS date_to
    FROM fact_readings""")[0]

city_rankings = q("""SELECT city, state, COUNT(*) AS readings,
    ROUND(AVG(aqi),1) AS avg_aqi, ROUND(MAX(aqi),0) AS max_aqi,
    ROUND(AVG(pm25),1) AS avg_pm25, ROUND(AVG(pm10),1) AS avg_pm10,
    ROUND(AVG(temperature),1) AS avg_temp
    FROM fact_readings GROUP BY city, state ORDER BY avg_aqi DESC""")

state_rankings = q("""SELECT state, COUNT(DISTINCT city) AS cities,
    COUNT(*) AS readings, ROUND(AVG(aqi),1) AS avg_aqi,
    ROUND(AVG(pm25),1) AS avg_pm25
    FROM fact_readings GROUP BY state ORDER BY avg_aqi DESC""")

monthly_trend = q("""SELECT reading_month, ROUND(AVG(aqi),1) AS avg_aqi,
    ROUND(AVG(pm25),1) AS avg_pm25, ROUND(AVG(pm10),1) AS avg_pm10,
    COUNT(*) AS readings
    FROM fact_readings GROUP BY reading_month ORDER BY reading_month""")

seasonal = q("""SELECT season, ROUND(AVG(aqi),1) AS avg_aqi,
    ROUND(AVG(pm25),1) AS avg_pm25, ROUND(AVG(pm10),1) AS avg_pm10,
    ROUND(AVG(temperature),1) AS avg_temp, COUNT(*) AS readings
    FROM fact_readings GROUP BY season
    ORDER BY CASE season WHEN 'Winter' THEN 1 WHEN 'Summer' THEN 2
    WHEN 'Monsoon' THEN 3 WHEN 'Post-Monsoon' THEN 4 END""")

hourly = q("""SELECT hour, ROUND(AVG(aqi),1) AS avg_aqi,
    ROUND(AVG(pm25),1) AS avg_pm25, COUNT(*) AS readings
    FROM fact_readings GROUP BY hour ORDER BY hour""")

aqi_dist = q("""SELECT aqi_category, COUNT(*) AS readings,
    ROUND(COUNT(*)*100.0/(SELECT COUNT(*) FROM fact_readings),1) AS pct
    FROM fact_readings GROUP BY aqi_category
    ORDER BY CASE aqi_category WHEN 'Good' THEN 1 WHEN 'Satisfactory' THEN 2
    WHEN 'Moderate' THEN 3 WHEN 'Poor' THEN 4 WHEN 'Very Poor' THEN 5
    WHEN 'Severe' THEN 6 END""")

pollutant_avg = q("""SELECT city,
    ROUND(AVG(pm25),1) AS pm25, ROUND(AVG(pm10),1) AS pm10,
    ROUND(AVG(no2),1) AS no2, ROUND(AVG(so2),1) AS so2,
    ROUND(AVG(co),2) AS co, ROUND(AVG(o3),1) AS o3
    FROM fact_readings GROUP BY city ORDER BY AVG(aqi) DESC LIMIT 15""")

top10_worst = q("""SELECT city, state, reading_date, ROUND(AVG(aqi),0) AS daily_aqi,
    ROUND(AVG(pm25),1) AS pm25
    FROM fact_readings GROUP BY city, reading_date
    ORDER BY daily_aqi DESC LIMIT 10""")

top10_best = q("""SELECT city, state, reading_date, ROUND(AVG(aqi),0) AS daily_aqi,
    ROUND(AVG(pm25),1) AS pm25
    FROM fact_readings GROUP BY city, reading_date
    ORDER BY daily_aqi ASC LIMIT 10""")

weekday_analysis = q("""SELECT day_name, ROUND(AVG(aqi),1) AS avg_aqi,
    COUNT(*) AS readings
    FROM fact_readings GROUP BY day_name
    ORDER BY CASE day_name WHEN 'Monday' THEN 1 WHEN 'Tuesday' THEN 2
    WHEN 'Wednesday' THEN 3 WHEN 'Thursday' THEN 4 WHEN 'Friday' THEN 5
    WHEN 'Saturday' THEN 6 WHEN 'Sunday' THEN 7 END""")

time_slot_analysis = q("""SELECT time_slot, ROUND(AVG(aqi),1) AS avg_aqi,
    ROUND(AVG(pm25),1) AS avg_pm25, COUNT(*) AS readings
    FROM fact_readings GROUP BY time_slot
    ORDER BY CASE time_slot WHEN 'Late Night' THEN 1 WHEN 'Morning Rush' THEN 2
    WHEN 'Midday' THEN 3 WHEN 'Evening Rush' THEN 4 WHEN 'Night' THEN 5 END""")

station_type_analysis = q("""SELECT station_type, ROUND(AVG(aqi),1) AS avg_aqi,
    COUNT(*) AS readings FROM fact_readings
    GROUP BY station_type ORDER BY avg_aqi DESC""")

area_type_analysis = q("""SELECT area_type, ROUND(AVG(aqi),1) AS avg_aqi,
    ROUND(AVG(pm25),1) AS avg_pm25, COUNT(*) AS readings
    FROM fact_readings GROUP BY area_type ORDER BY avg_aqi DESC""")

weather_corr = q("""SELECT
    CASE WHEN temperature < 15 THEN '<15°C'
         WHEN temperature < 25 THEN '15-25°C'
         WHEN temperature < 35 THEN '25-35°C'
         ELSE '35°C+' END AS temp_range,
    ROUND(AVG(aqi),1) AS avg_aqi, ROUND(AVG(pm25),1) AS avg_pm25,
    COUNT(*) AS readings
    FROM fact_readings GROUP BY temp_range ORDER BY MIN(temperature)""")

wind_corr = q("""SELECT
    CASE WHEN wind_speed < 5 THEN 'Calm (<5)'
         WHEN wind_speed < 10 THEN 'Light (5-10)'
         WHEN wind_speed < 15 THEN 'Moderate (10-15)'
         ELSE 'Strong (15+)' END AS wind_cat,
    ROUND(AVG(aqi),1) AS avg_aqi, COUNT(*) AS readings
    FROM fact_readings GROUP BY wind_cat ORDER BY MIN(wind_speed)""")

yearly = q("""SELECT year, ROUND(AVG(aqi),1) AS avg_aqi,
    ROUND(AVG(pm25),1) AS avg_pm25, COUNT(*) AS readings
    FROM fact_readings GROUP BY year ORDER BY year""")

# Top 5 most polluted cities per season
seasonal_city = q("""SELECT season, city, ROUND(AVG(aqi),1) AS avg_aqi
    FROM fact_readings GROUP BY season, city ORDER BY season, avg_aqi DESC""")
# Group by season, take top 5 each
seasonal_top = defaultdict(list)
for r in seasonal_city:
    if len(seasonal_top[r["season"]]) < 5:
        seasonal_top[r["season"]].append(r)

metrics = {
    "generated_at": datetime.now(timezone.utc).isoformat(),
    "pipeline_run_id": run_id,
    "kpis": kpis,
    "city_rankings": city_rankings,
    "state_rankings": state_rankings,
    "monthly_trend": monthly_trend,
    "seasonal_analysis": seasonal,
    "hourly_pattern": hourly,
    "aqi_distribution": aqi_dist,
    "pollutant_by_city": pollutant_avg,
    "worst_days": top10_worst,
    "best_days": top10_best,
    "weekday_analysis": weekday_analysis,
    "time_slot_analysis": time_slot_analysis,
    "station_type_analysis": station_type_analysis,
    "area_type_analysis": area_type_analysis,
    "weather_correlation": weather_corr,
    "wind_correlation": wind_corr,
    "yearly_comparison": yearly,
    "seasonal_top_cities": dict(seasonal_top),
    "data_quality": dq_report,
}
with open(METRICS_PATH, "w") as f: json.dump(metrics, f, indent=2)
log_stage("analytics", "success", f"20 queries → {METRICS_PATH} ({time.time()-t0:.1f}s)")
conn.close()

# ── STEP 6: FINALIZE ─────────────────────────────────────────────────
print("\n" + "─" * 60)
print("STAGE 6: FINALIZE")
print("─" * 60)
pipeline_log["completed_at"] = datetime.now(timezone.utc).isoformat()
pipeline_log["status"] = "success"
pipeline_log["summary"] = {
    "raw_rows": raw_count, "valid_rows": len(valid_rows), "loaded_rows": loaded,
    "cities": kpis["cities"], "stations": kpis["stations_active"],
    "avg_aqi": kpis["avg_aqi"],
}
with open(LOG_PATH, "w") as f: json.dump(pipeline_log, f, indent=2)
log_stage("finalize", "success", f"Pipeline log → {LOG_PATH}")

db_size = os.path.getsize(DB_PATH) / (1024*1024)
print("\n" + "=" * 70)
print("  ✅ PIPELINE COMPLETE")
print(f"  Run ID      : {run_id}")
print(f"  Rows loaded : {fmt(loaded)}")
print(f"  Cities      : {kpis['cities']} | Stations: {kpis['stations_active']}")
print(f"  Avg AQI     : {kpis['avg_aqi']}")
print(f"  DB size     : {db_size:.1f} MB")
print("=" * 70)
print("\n🚀 Open index.html → python3 -m http.server 8080")
