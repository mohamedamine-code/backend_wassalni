from flask import Flask, request, jsonify
from datetime import datetime, timezone
from collections import deque, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock, Thread
from pymongo import MongoClient
from geopy.distance import geodesic
import os
import re
import time
import json

app = Flask(__name__)

# ── Configuration ─────────────────────────────────────────────────────────────
ROUTER_SECRET = os.getenv("ROUTER_SECRET", "router-transtu-secret")
APP_API_KEY = "transtu-app-2026-secret-key"  # used by Flutter in header
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
STATIC_SEGMENT_TIME = 2.5  # minutes between any two adjacent stations (legacy)

# ── ETA Calculation Constants ─────────────────────────────────────────────────
STATIC_SEGMENT_TIMES = {
    '78':  2.5,
    '14A': 3.0,
    '38B': 2.8,
    '38C': 2.8,
    'M1':  2.2,
    'M2':  2.0,
    'M3':  2.3,
    'M4':  2.1,
    'M5':  2.4,
    'TGM': 4.5,
}
DEFAULT_SEGMENT_TIME = 2.5  # minutes

# ── Station arrival config ────────────────────────────────────────────────────
ARRIVAL_RADIUS_M = 50
_stations_path = os.path.join(os.path.dirname(__file__), "stations_m3_m5.json")
with open(_stations_path, encoding="utf-8") as _f:
    STATIONS = json.load(_f)

STATION_BY_ID = {s["id"]: s for s in STATIONS}

_line_groups: dict = defaultdict(list)
for _s in STATIONS:
    _line_groups[_s["line"]].append(_s["id"])

STATION_GRAPH: dict = defaultdict(list)
for _line_stations in _line_groups.values():
    for _i in range(len(_line_stations) - 1):
        _a, _b = _line_stations[_i], _line_stations[_i + 1]
        if _b not in STATION_GRAPH[_a]:
            STATION_GRAPH[_a].append(_b)
        if _a not in STATION_GRAPH[_b]:
            STATION_GRAPH[_b].append(_a)

# ── Station data initialization ───────────────────────────────────────────────
STATIONS_DATA = {}
if os.path.exists(_stations_path):
    with open(_stations_path, encoding="utf-8") as _f:
        _raw = json.load(_f)
    for _s in _raw:
        STATIONS_DATA[_s['id']] = _s

# ── Mock station coordinates for lines not in JSON ───────────────────────────
MOCK_STATION_COORDS = {
    '78_1': (36.8190, 10.1720),
    '78_2': (36.8165, 10.1756),
    '78_3': (36.8210, 10.1680),
    '78_4': (36.8230, 10.1650),
    '78_5': (36.8062, 10.1809),
    '14a_1': (36.8175, 10.1785),
    '14a_2': (36.8155, 10.1810),
    '14a_3': (36.8080, 10.1850),
    '14a_4': (36.7950, 10.1900),
    '14a_5': (36.7800, 10.1950),
    'm1_1': (36.8190, 10.1720),
    'm1_2': (36.8175, 10.1785),
    'm1_3': (36.8155, 10.1810),
    'm1_4': (36.8080, 10.1850),
    'm1_5': (36.8062, 10.1809),
    'm1_6': (36.7900, 10.1900),
    'm1_7': (36.7750, 10.1950),
    'm2_1': (36.8190, 10.1720),
    'm2_2': (36.8175, 10.1785),
    'm2_3': (36.8200, 10.1830),
    'm2_4': (36.8280, 10.1900),
    'm2_5': (36.8320, 10.1970),
    'm2_6': (36.8640, 10.1950),
    'm3_1': (36.8190, 10.1720),
    'm3_2': (36.8210, 10.1680),
    'm3_3': (36.8230, 10.1650),
    'm3_4': (36.8260, 10.1600),
    'm3_5': (36.8400, 10.1700),
    'm3_6': (36.8480, 10.1750),
    'm3_7': (36.8600, 10.1900),
    'tgm_1': (36.8190, 10.1720),
    'tgm_2': (36.8180, 10.3050),
    'tgm_3': (36.8525, 10.3234),
    'tgm_4': (36.8689, 10.3411),
    'tgm_5': (36.8781, 10.3247),
}

# ── In-memory storage ─────────────────────────────────────────────────────────
latest_gps = {
    "latitude":  "0.0000000000",
    "longitude": "0.0000000000",
    "speed":     "0.0000000000",
    "altitude":  "0.0000000000",
    "timestamp": None
}
gps_history = deque(maxlen=50)
rate_limit_store = defaultdict(list)
HISTORY_CACHE_TTL_SECONDS = 60
history_cache = {
    "value": None,
    "expires_at": 0.0
}
history_cache_lock = Lock()
mongo_client = None
mongo_collection = None
arrivals_collection = None
db = None

# ── Helpers ───────────────────────────────────────────────────────────────────
def get_station_coords(station_id):
    """
    Get latitude and longitude of a station.
    Tries mock coords first (case-insensitive), then JSON data.
    Returns (lat, lon) tuple or None.
    """
    # Try lowercase version first
    sid = station_id.lower().strip()
    if sid in MOCK_STATION_COORDS:
        return MOCK_STATION_COORDS[sid]
    # Try original casing in JSON data
    if station_id in STATIONS_DATA:
        s = STATIONS_DATA[station_id]
        return (s.get('lat'), s.get('lng'))
    # Try lowercase in JSON data as fallback
    if sid in STATIONS_DATA:
        s = STATIONS_DATA[sid]
        return (s.get('lat'), s.get('lng'))
    return None
def get_client_ip():
    """
    Retrieve the client's IP address from the request headers.
    Prioritizes 'X-Forwarded-For' if present, otherwise uses remote_addr.
    """
    return request.headers.get("X-Forwarded-For", request.remote_addr).split(",")[0].strip()

def is_rate_limited(key, max_requests, window_seconds):
    """
    Check if a key (e.g., IP) has exceeded the allowed number of requests in a time window.
    Returns True if rate limited, False otherwise.
    """
    now = time.time()
    store_key = f"{key}:{max_requests}:{window_seconds}"
    rate_limit_store[store_key] = [t for t in rate_limit_store[store_key] if now - t < window_seconds]
    if len(rate_limit_store[store_key]) >= max_requests:
        return True
    rate_limit_store[store_key].append(now)
    return False


def get_mongo_collection():
    """
    Lazily initialize and return the MongoDB collection.
    """
    global mongo_client, mongo_collection
    if mongo_collection is not None:
        return mongo_collection

    mongo_client = MongoClient(MONGO_URI)
    db = mongo_client["gps_tracker"]
    mongo_collection = db["gps_records"]
    mongo_collection.create_index(
        [("vehicle_id", 1), ("timestamp", 1)],
        unique=True
    )
    return mongo_collection


def get_arrivals_collection():
    global mongo_client, arrivals_collection
    if arrivals_collection is not None:
        return arrivals_collection
    if mongo_client is None:
        mongo_client = MongoClient(MONGO_URI)
    db = mongo_client["gps_tracker"]
    arrivals_collection = db["arrivals"]
    arrivals_collection.create_index(
        [("vehicle_id", 1), ("station_id", 1), ("timestamp", 1)],
        unique=True
    )
    return arrivals_collection


def detect_station_arrival(vehicle_id, lat, lon, timestamp):
    pos = (lat, lon)
    for station in STATIONS:
        dist = geodesic(pos, (station["lat"], station["lng"])).meters
        if dist <= ARRIVAL_RADIUS_M:
            doc = {
                "vehicle_id":   vehicle_id,
                "station_id":   station["id"],
                "station_name": station["name"],
                "lat":          lat,
                "lon":          lon,
                "timestamp":    timestamp,
            }
            try:
                col = get_arrivals_collection()
                col.insert_one(doc)
                print(f"[ARRIVAL] {vehicle_id} at {station['name']} ({dist:.1f}m)")
            except Exception as exc:
                # DuplicateKeyError silently ignored; other errors logged
                if "duplicate key" not in str(exc).lower():
                    print(f"[ARRIVAL ERROR] {exc}")
            return station
    return None


def _bfs_route(start_id, end_id):
    """BFS on STATION_GRAPH; returns ordered list of station IDs or None."""
    if start_id == end_id:
        return [start_id]
    visited = {start_id}
    queue = deque([[start_id]])
    while queue:
        path = queue.popleft()
        for neighbor in STATION_GRAPH[path[-1]]:
            if neighbor == end_id:
                return path + [end_id]
            if neighbor not in visited:
                visited.add(neighbor)
                queue.append(path + [neighbor])
    return None

def calculate_eta(vehicle_id, station_ids, line_id):
    """
    Calculate ETA for a list of ordered station IDs.
    Uses real vehicle GPS position if available,
    falls back to static segment times.
    Returns dict with eta_minutes and segment breakdown.
    """
    global db
    
    segment_time = STATIC_SEGMENT_TIMES.get(line_id, DEFAULT_SEGMENT_TIME)
    segments = []
    total_eta = 0.0

    # Try to get real vehicle position from MongoDB
    vehicle_pos = None
    vehicle_speed = 30.0
    
    try:
        if db is None:
            client = MongoClient(MONGO_URI)
            db = client["gps_tracker"]
        
        gps_doc = db.gps_records.find_one(
            {'vehicle_id': vehicle_id},
            sort=[('timestamp', -1)]
        )
        if gps_doc:
            lat_val = gps_doc.get('latitude')
            lon_val = gps_doc.get('longitude')
            spd_val = gps_doc.get('speed', 30.0)
            if lat_val is not None and lon_val is not None:
                vehicle_pos = (float(lat_val), float(lon_val))
                vehicle_speed = float(spd_val) if spd_val else 30.0
    except Exception:
        vehicle_speed = 30.0

    for i, station_id in enumerate(station_ids):
        coords = get_station_coords(station_id)
        if coords is None:
            continue

        if i == 0 and vehicle_pos:
            # First segment: calculate from real vehicle position
            dist_m = geodesic(vehicle_pos, coords).meters
            # time = distance / speed (convert km/h to m/min)
            speed_m_per_min = max(vehicle_speed, 5) * 1000 / 60
            seg_time = dist_m / speed_m_per_min
            seg_time = round(min(seg_time, segment_time * 2), 1)
        else:
            seg_time = segment_time

        total_eta += seg_time
        segments.append({
            'station_id': station_id,
            'eta_minutes': round(total_eta, 1),
            'segment_time': round(seg_time, 1),
        })

    return {
        'total_eta_minutes': round(total_eta, 1),
        'segments': segments,
        'vehicle_position': {
            'lat': vehicle_pos[0],
            'lng': vehicle_pos[1],
        } if vehicle_pos else None,
        'vehicle_speed_kmh': round(vehicle_speed, 1),
        'calculation_method': 'gps_assisted' if vehicle_pos else 'static',
    }

def _find_vehicle_segment(route_ids, veh_lat, veh_lon):
    """
    Return (prev_id, next_id, dist_to_next_m, segment_dist_m) for the
    segment in route_ids that the vehicle is closest to lying on.
    Uses the extra-distance heuristic: dist(A,V)+dist(V,B)-dist(A,B)
    is minimal (≈0) when V lies on segment AB.
    """
    veh_pos = (veh_lat, veh_lon)
    best_extra = float("inf")
    best = None
    for i in range(len(route_ids) - 1):
        a = STATION_BY_ID[route_ids[i]]
        b = STATION_BY_ID[route_ids[i + 1]]
        a_pos = (a["lat"], a["lng"])
        b_pos = (b["lat"], b["lng"])
        d_ab = geodesic(a_pos, b_pos).meters
        d_av = geodesic(a_pos, veh_pos).meters
        d_vb = geodesic(veh_pos, b_pos).meters
        extra = d_av + d_vb - d_ab
        if extra < best_extra:
            best_extra = extra
            best = (route_ids[i], route_ids[i + 1], d_vb, d_ab)
    return best


def validate_gps_params(secret, lat, lon, spd, alt, vehicle_id):
    """
    Validate incoming GPS parameters and return parsed values.
    """
    errors = []
    parsed = {}

    if secret != ROUTER_SECRET:
        errors.append("invalid secret")

    try:
        parsed["lat"] = float(lat)
        if parsed["lat"] < -90.0 or parsed["lat"] > 90.0:
            errors.append("lat out of range")
    except (TypeError, ValueError):
        errors.append("lat is not a valid float")

    try:
        parsed["lon"] = float(lon)
        if parsed["lon"] < -180.0 or parsed["lon"] > 180.0:
            errors.append("lon out of range")
    except (TypeError, ValueError):
        errors.append("lon is not a valid float")

    try:
        parsed["spd"] = float(spd)
        if parsed["spd"] < 0.0:
            errors.append("speed must be non-negative")
    except (TypeError, ValueError):
        errors.append("speed is not a valid float")

    try:
        parsed["alt"] = float(alt)
        if parsed["alt"] < -500.0 or parsed["alt"] > 10000.0:
            errors.append("altitude out of range")
    except (TypeError, ValueError):
        errors.append("altitude is not a valid float")

    if not isinstance(vehicle_id, str) or not vehicle_id.strip():
        errors.append("invalid vehicle_id")
    elif not re.fullmatch(r"[A-Za-z0-9_-]+", vehicle_id):
        errors.append("invalid vehicle_id")
    else:
        parsed["vehicle_id"] = vehicle_id

    return parsed, errors


def query_latest_gps():
    """
    Return a copy of the latest GPS data.
    """
    return dict(latest_gps)


def query_history_cached():
    """
    Return a cached snapshot of recent GPS history.
    Uses a TTL cache to avoid rebuilding the list too frequently.
    """
    now = time.time()
    with history_cache_lock:
        if history_cache["value"] is not None and now < history_cache["expires_at"]:
            return list(history_cache["value"])

    # Build history snapshot outside lock, then publish cache atomically.
    fresh_history = list(gps_history)
    with history_cache_lock:
        history_cache["value"] = fresh_history
        history_cache["expires_at"] = now + HISTORY_CACHE_TTL_SECONDS
        return list(history_cache["value"])


def query_gps_status():
    """
    Return the online status of the vehicle based on the latest GPS timestamp.
    Includes whether online, last seen timestamp, and seconds since last update.
    """
    if latest_gps["timestamp"] is None:
        online = False
        seconds_ago = None
    else:
        last = datetime.fromisoformat(latest_gps["timestamp"])
        seconds_ago = (datetime.now(timezone.utc) - last).total_seconds()
        online = seconds_ago < 120
    return {
        "online": online,
        "last_seen": latest_gps["timestamp"],
        "seconds_ago": round(seconds_ago) if seconds_ago is not None else None
    }

# ── Global auth check (runs before EVERY request) ────────────────────────────
@app.before_request
def global_auth():
    """
    Global authentication check for every request.
    Allows access if the correct API key is in the header (App) or secret is in the URL (Router).
    Blocks all other requests as unauthorized.
    """
    ip = get_client_ip()

    if request.path == "/health":
        return

    # Check header key (Flutter app)
    if request.headers.get("X-API-Key") == APP_API_KEY:
        return  # authorized

    # Check secret in URL path (router)
    if request.path.startswith("/api/gps/"):
        parts = request.path.strip("/").split("/")
        if len(parts) >= 3 and parts[2] == ROUTER_SECRET:
            return  # authorized
        return jsonify({"error": "unauthorized"}), 401

    # Block everything else
    print(f"[BLOCKED] Unauthorized request from {ip} → {request.path}")
    return jsonify({"error": "unauthorized"}), 401

# ── Global rate limiter ───────────────────────────────────────────────────────
@app.before_request
def global_rate_limit():
    """
    Global rate limiter for all endpoints.
    Limits each IP to 10 requests per minute across all endpoints.
    """
    ip = get_client_ip()
    if is_rate_limited(ip, 60, 60):
        print(f"[RATE LIMITED] {ip} exceeded limit")
        return jsonify({"error": "rate limited"}), 429

# ── Headers for all responses ─────────────────────────────────────────────────
@app.after_request
def add_headers(response):
    """
    Add custom headers to all responses for CORS and ngrok compatibility.
    """
    response.headers["ngrok-skip-browser-warning"] = "true"
    response.headers["Access-Control-Allow-Origin"] = "*"
    return response

# ── Router → Server (GET /api/gps/SECRET/LAT/LON/SPD/ALT/vehicle_id) ────────────
@app.route("/api/gps/<secret>/<lat>/<lon>/<spd>/<alt>/<vehicle_id>", methods=["GET"])
def receive_gps_path(secret, lat, lon, spd, alt, vehicle_id):
    """
    Receive GPS data from the router via URL path parameters.
    Updates the latest GPS info and appends to history.
    """
    alt = alt.rstrip('. ')
    lat = lat.rstrip('. ')
    lon = lon.rstrip('. ')
    spd = spd.rstrip('. ')
    vehicle_id = vehicle_id.rstrip('. ')
    parsed, errors = validate_gps_params(secret, lat, lon, spd, alt, vehicle_id)
    if errors:
        status = 401 if "invalid secret" in errors else 400
        if status == 401:
            return jsonify({"error": "unauthorized"}), 401
        return jsonify({"error": "Validation failed", "details": errors}), 400

    now = datetime.now(timezone.utc).isoformat()
    latest_gps["latitude"] = "{:.10f}".format(parsed["lat"])
    latest_gps["longitude"] = "{:.10f}".format(parsed["lon"])
    latest_gps["speed"] = "{:.10f}".format(parsed["spd"])
    latest_gps["altitude"] = "{:.10f}".format(parsed["alt"])
    latest_gps["timestamp"] = now
    latest_gps["vehicle_id"] = parsed["vehicle_id"]
    gps_history.append(dict(latest_gps))

    doc = {
        "timestamp": now,
        "latitude": parsed["lat"],
        "longitude": parsed["lon"],
        "speed": parsed["spd"],
        "altitude": parsed["alt"],
        "vehicle_id": parsed["vehicle_id"],
        "client_ip": get_client_ip(),
        "request_url": request.url,
        "server_timestamp": now
    }

    try:
        collection = get_mongo_collection()
        result = collection.insert_one(doc)
    except Exception as exc:
        print(f"[DB ERROR] insert failed: {exc}")
        return jsonify({"error": "internal server error"}), 500

    Thread(
        target=detect_station_arrival,
        args=(parsed["vehicle_id"], parsed["lat"], parsed["lon"], now),
        daemon=True
    ).start()

    print(f"[GPS] {get_client_ip()} → {latest_gps}")
    return jsonify({"message": "GPS data stored", "id": str(result.inserted_id)}), 201

# ── App → Server: latest position (GET /api/gps) ─────────────────────────────
@app.route("/api/gps", methods=["GET"])
def get_gps():
    """
    Return the latest GPS data (App endpoint).
    """
    return jsonify(latest_gps), 200

# ── App → Server: history trail (GET /api/gps/history) ───────────────────────
@app.route("/api/gps/history", methods=["GET"])
def get_history():
    """
    Return the recent GPS history trail (App endpoint).
    """
    return jsonify(list(gps_history)), 200

# ── App → Server: vehicle status (GET /api/status) ───────────────────────────
@app.route("/api/status", methods=["GET"])
def get_status():
    """
    Return the vehicle's online status and last seen info (App endpoint).
    """
    if latest_gps["timestamp"] is None:
        online = False
        seconds_ago = None
    else:
        last = datetime.fromisoformat(latest_gps["timestamp"])
        seconds_ago = (datetime.now(timezone.utc) - last).total_seconds()
        online = seconds_ago < 120
    return jsonify({
        "online": online,
        "last_seen": latest_gps["timestamp"],
        "seconds_ago": round(seconds_ago) if seconds_ago is not None else None
    }), 200


# ── Health check ─────────────────────────────────────────────────────────────
@app.route("/health", methods=["GET"])
def health():
    """
    Return backend health status.
    """
    return jsonify({"status": "ok"}), 200


# ── App → Server: aggregated snapshot (GET /api/snapshot) ───────────────────
@app.route("/api/snapshot", methods=["GET"])
def get_snapshot():
    """
    Return an aggregated snapshot of latest GPS, history, and status.
    Uses parallel threads to fetch each part efficiently.
    """
    tasks = {
        "latest": query_latest_gps,
        "history": query_history_cached,
        "status": query_gps_status,
    }
    snapshot = {}

    with ThreadPoolExecutor(max_workers=3) as executor:
        future_to_part = {
            executor.submit(task): part
            for part, task in tasks.items()
        }

        for future in as_completed(future_to_part):
            part = future_to_part[future]
            try:
                snapshot[part] = future.result()
            except Exception as exc:
                print(f"[SNAPSHOT ERROR] part={part} error={exc}")
                return jsonify({
                    "error": "snapshot query failed",
                    "failed_part": part
                }), 500

    return jsonify({
        "latest": snapshot["latest"],
        "history": snapshot["history"],
        "status": snapshot["status"]
    }), 200

# ── App → Server: latest position by vehicle (GET /api/vehicles/<id>/position) ─
@app.route("/api/vehicles/<vehicle_id>/position", methods=["GET"])
def get_vehicle_position(vehicle_id):
    try:
        collection = get_mongo_collection()
        doc = collection.find_one(
            {"vehicle_id": vehicle_id},
            sort=[("timestamp", -1)]
        )
    except Exception as exc:
        print(f"[DB ERROR] position query failed: {exc}")
        return jsonify({"error": "internal server error"}), 500

    if doc is None:
        return jsonify({"error": "vehicle not found"}), 404

    ts = doc.get("timestamp")
    if ts is None:
        online = False
    else:
        seconds_ago = (datetime.now(timezone.utc) - datetime.fromisoformat(ts)).total_seconds()
        online = seconds_ago < 120

    return jsonify({
        "vehicle_id": doc["vehicle_id"],
        "latitude":   doc["latitude"],
        "longitude":  doc["longitude"],
        "speed":      doc["speed"],
        "timestamp":  ts,
        "online":     online,
    }), 200

# ── App → Server: route ETA (POST /api/route) ────────────────────────────────
@app.route("/api/route", methods=["POST"])
def get_route():
    body = request.get_json(force=True, silent=True) or {}
    from_id    = body.get("from")
    to_id      = body.get("to")
    vehicle_id = body.get("vehicle_id")

    if not from_id or not to_id or not vehicle_id:
        return jsonify({"error": "missing required fields: from, to, vehicle_id"}), 400

    if from_id not in STATION_BY_ID:
        return jsonify({"error": f"station not found: {from_id}"}), 404
    if to_id not in STATION_BY_ID:
        return jsonify({"error": f"station not found: {to_id}"}), 404

    try:
        col = get_mongo_collection()
        doc = col.find_one({"vehicle_id": vehicle_id}, sort=[("timestamp", -1)])
    except Exception as exc:
        print(f"[ROUTE ERROR] DB query failed: {exc}")
        return jsonify({"error": "internal server error"}), 500

    if doc is None:
        return jsonify({"error": "vehicle not found"}), 404

    veh_lat = float(doc["latitude"])
    veh_lon = float(doc["longitude"])

    route_ids = _bfs_route(from_id, to_id)
    if route_ids is None:
        return jsonify({"error": "no route found between stations"}), 404

    _, next_id, dist_to_next_m, seg_dist_m = _find_vehicle_segment(
        route_ids, veh_lat, veh_lon
    )

    remaining_to_next = (
        (dist_to_next_m / seg_dist_m) * STATIC_SEGMENT_TIME
        if seg_dist_m > 0 else 0.0
    )

    next_idx       = route_ids.index(next_id)
    hops_remaining = len(route_ids) - next_idx - 1
    eta_minutes    = remaining_to_next + hops_remaining * STATIC_SEGMENT_TIME

    return jsonify({
        "vehicle_id":           vehicle_id,
        "from":                 from_id,
        "to":                   to_id,
        "stations":             route_ids[next_idx:],
        "eta_minutes":          round(eta_minutes, 1),
        "distance_remaining_m": round(dist_to_next_m, 1),
        "next_station":         next_id,
        "updated_at":           datetime.now(timezone.utc).isoformat(),
    }), 200

# ── App → Server: ETA calculation (POST /api/eta) ────────────────────────────
@app.route('/api/eta', methods=['POST'])
def get_eta():
    """
    Calculate ETA for a trip.
    Body: {
      "vehicle_id": "M3",
      "line_id": "M3",
      "station_ids": ["m3_2", "m3_3", "m3_4", "m3_5"],
      "from_station": "m3_2",
      "to_station":   "m3_5"
    }
    Returns: {
      "eta_minutes": 9.2,
      "segments": [...],
      "vehicle_position": {...},
      "updated_at": "ISO timestamp"
    }
    """
    data = request.get_json(force=True, silent=True) or {}
    vehicle_id  = data.get('vehicle_id', 'M3')
    line_id     = data.get('line_id', 'M3')
    station_ids = data.get('station_ids', [])

    # Normalize station IDs to lowercase for case-insensitive matching
    station_ids = [sid.lower().strip() for sid in station_ids if isinstance(sid, str) and sid.strip()]

    if not station_ids:
        return jsonify({'error': 'station_ids is required'}), 400

    result = calculate_eta(vehicle_id, station_ids, line_id)
    result['updated_at'] = datetime.utcnow().isoformat() + 'Z'
    result['vehicle_id'] = vehicle_id
    result['line_id']    = line_id

    return jsonify(result), 200

# ── App → Server: ETA by vehicle (GET /api/eta/<vehicle_id>) ──────────────────
@app.route('/api/eta/<vehicle_id>', methods=['GET'])
def get_eta_by_vehicle(vehicle_id):
    """
    Get latest ETA for an active trip by vehicle_id.
    Query params: line_id, station_ids (comma separated)
    """
    line_id     = request.args.get('line_id', 'M3')
    station_ids = request.args.get('station_ids', '').split(',')
    station_ids = [s.strip() for s in station_ids if s.strip()]

    if not station_ids:
        return jsonify({'error': 'station_ids param required'}), 400

    result = calculate_eta(vehicle_id, station_ids, line_id)
    result['updated_at'] = datetime.utcnow().isoformat() + 'Z'
    result['vehicle_id'] = vehicle_id

    return jsonify(result), 200

# ── Fallback POST ─────────────────────────────────────────────────────────────
@app.route("/api/gps", methods=["POST"])
def receive_gps_post():
    """
    Receive GPS data via POST request (App endpoint).
    Updates the latest GPS info and appends to history.
    """
    data = request.get_json(force=True, silent=True) or {}
    try:
        for k in ["latitude", "longitude", "speed", "altitude"]:
            if k in data:
                latest_gps[k] = "{:.10f}".format(float(data[k]))
        latest_gps["timestamp"] = datetime.now(timezone.utc).isoformat()
        gps_history.append(dict(latest_gps))
        print(f"[POST] {get_client_ip()} → {data}")
        return jsonify({"status": "ok"}), 200
    except ValueError:
        return jsonify({"error": "invalid data"}), 400

if __name__ == "__main__":
    print("Flask GPS Server running on http://0.0.0.0:5000")
    print(f"Router URL : /api/gps/{ROUTER_SECRET}/LAT/LON/SPD/ALT/vehicle_id")
    print(f"App header : X-API-Key: {APP_API_KEY}")
    app.run(host="0.0.0.0", port=5000, debug=False)