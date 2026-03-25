from flask import Flask, request, jsonify
from datetime import datetime, timezone
from collections import deque, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock
import time

app = Flask(__name__)

# ── Configuration ─────────────────────────────────────────────────────────────
ROUTER_SECRET = "router-transtu-secret"   # used by router in URL path
APP_API_KEY   = "transtu-app-2026-secret-key"  # used by Flutter in header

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

# ── Helpers ───────────────────────────────────────────────────────────────────
def get_client_ip():
    return request.headers.get("X-Forwarded-For", request.remote_addr).split(",")[0].strip()

def is_rate_limited(key, max_requests, window_seconds):
    now = time.time()
    store_key = f"{key}:{max_requests}:{window_seconds}"
    rate_limit_store[store_key] = [t for t in rate_limit_store[store_key] if now - t < window_seconds]
    if len(rate_limit_store[store_key]) >= max_requests:
        return True
    rate_limit_store[store_key].append(now)
    return False


def query_latest_gps():
    return dict(latest_gps)


def query_history_cached():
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
    Every request must provide either:
      - Router: ROUTER_SECRET in the URL path  e.g. /api/gps/router-transtu-secret/...
      - App:    APP_API_KEY in the header       e.g. X-API-Key: transtu-app-2026-secret-key
    """
    ip = get_client_ip()

    # Check header key (Flutter app)
    if request.headers.get("X-API-Key") == APP_API_KEY:
        return  # authorized

    # Check secret in URL path (router)
    if ROUTER_SECRET in request.path:
        return  # authorized

    # Block everything else
    print(f"[BLOCKED] Unauthorized request from {ip} → {request.path}")
    return jsonify({"error": "unauthorized"}), 401

# ── Global rate limiter ───────────────────────────────────────────────────────
@app.before_request
def global_rate_limit():
    ip = get_client_ip()
    # Allow max 10 requests per minute per IP across all endpoints
    if is_rate_limited(ip, 10, 60):
        print(f"[RATE LIMITED] {ip} exceeded limit")
        return jsonify({"error": "rate limited"}), 429

# ── Headers for all responses ─────────────────────────────────────────────────
@app.after_request
def add_headers(response):
    response.headers["ngrok-skip-browser-warning"] = "true"
    response.headers["Access-Control-Allow-Origin"] = "*"
    return response

# ── Router → Server (GET /api/gps/SECRET/LAT/LON/SPD/ALT) ───────────────────
@app.route("/api/gps/<secret>/<lat>/<lon>/<spd>/<alt>", methods=["GET"])
def receive_gps_path(secret, lat, lon, spd, alt):
    try:
        now = datetime.now(timezone.utc).isoformat()
        latest_gps["latitude"]  = "{:.10f}".format(float(lat.strip('.')))
        latest_gps["longitude"] = "{:.10f}".format(float(lon.strip('.')))
        latest_gps["speed"]     = "{:.10f}".format(float(spd.strip('.')))
        latest_gps["altitude"]  = "{:.10f}".format(float(alt.strip('.')))
        latest_gps["timestamp"] = now
        gps_history.append(dict(latest_gps))
        print(f"[GPS] {get_client_ip()} → {latest_gps}")
        return jsonify({"status": "ok"}), 200
    except ValueError:
        return jsonify({"error": "invalid coordinates"}), 400

# ── App → Server: latest position (GET /api/gps) ─────────────────────────────
@app.route("/api/gps", methods=["GET"])
def get_gps():
    return jsonify(latest_gps), 200

# ── App → Server: history trail (GET /api/gps/history) ───────────────────────
@app.route("/api/gps/history", methods=["GET"])
def get_history():
    return jsonify(list(gps_history)), 200

# ── App → Server: vehicle status (GET /api/status) ───────────────────────────
@app.route("/api/status", methods=["GET"])
def get_status():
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


# ── App → Server: aggregated snapshot (GET /api/snapshot) ───────────────────
@app.route("/api/snapshot", methods=["GET"])
def get_snapshot():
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

# ── Fallback POST ─────────────────────────────────────────────────────────────
@app.route("/api/gps", methods=["POST"])
def receive_gps_post():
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
    print(f"Router URL : /api/gps/{ROUTER_SECRET}/LAT/LON/SPD/ALT")
    print(f"App header : X-API-Key: {APP_API_KEY}")
    app.run(host="0.0.0.0", port=5000, debug=False)