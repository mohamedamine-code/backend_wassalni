from flask import Flask, request, jsonify
from datetime import datetime, timezone
from collections import deque

app = Flask(__name__)

# Latest GPS position
latest_gps = {
    "latitude":  "0.0000000000",
    "longitude": "0.0000000000",
    "speed":     "0.0000000000",
    "altitude":  "0.0000000000",
    "timestamp": None
}

# Last 50 positions for history/trail
gps_history = deque(maxlen=50)

# ── Headers for all responses ────────────────────────────────────────────────
@app.after_request
def add_headers(response):
    response.headers["ngrok-skip-browser-warning"] = "true"
    response.headers["Access-Control-Allow-Origin"] = "*"
    return response

# ── Router → Server  (GET /api/gps/LAT/LON/SPD/ALT) ─────────────────────────
@app.route("/api/gps/<lat>/<lon>/<spd>/<alt>", methods=["GET"])
def receive_gps_path(lat, lon, spd, alt):
    now = datetime.now(timezone.utc).isoformat()
    latest_gps["latitude"]  = "{:.10f}".format(float(lat.strip('.')))
    latest_gps["longitude"] = "{:.10f}".format(float(lon.strip('.')))
    latest_gps["speed"]     = "{:.10f}".format(float(spd.strip('.')))
    latest_gps["altitude"]  = "{:.10f}".format(float(alt.strip('.')))
    latest_gps["timestamp"] = now
    # Append snapshot to history
    gps_history.append(dict(latest_gps))
    print("[GPS] " + str(latest_gps))
    return jsonify({"status": "ok"}), 200

# ── App → Server: latest position (GET /api/gps) ─────────────────────────────
@app.route("/api/gps", methods=["GET"])
def get_gps():
    return jsonify(latest_gps), 200

# ── App → Server: position history trail (GET /api/gps/history) ──────────────
@app.route("/api/gps/history", methods=["GET"])
def get_history():
    return jsonify(list(gps_history)), 200

# ── App → Server: vehicle online status (GET /api/status) ────────────────────
@app.route("/api/status", methods=["GET"])
def get_status():
    if latest_gps["timestamp"] is None:
        online = False
        seconds_ago = None
    else:
        last = datetime.fromisoformat(latest_gps["timestamp"].replace("Z", "+00:00"))
        seconds_ago = (datetime.now(timezone.utc) - last).total_seconds()
        online = seconds_ago < 120          # online if seen in last 2 minutes
    return jsonify({
        "online": online,
        "last_seen": latest_gps["timestamp"],
        "seconds_ago": round(seconds_ago) if seconds_ago is not None else None
    }), 200

# ── Fallback POST ─────────────────────────────────────────────────────────────
@app.route("/api/gps", methods=["POST"])
def receive_gps_post():
    data = request.get_json(force=True, silent=True) or {}
    for k in ["latitude", "longitude", "speed", "altitude"]:
        if k in data:
            latest_gps[k] = "{:.10f}".format(float(data[k]))
    latest_gps["timestamp"] = datetime.now(timezone.utc).isoformat()
    gps_history.append(dict(latest_gps))
    print("[POST] " + str(data))
    return jsonify({"status": "ok"}), 200

if __name__ == "__main__":
    print("Flask GPS Server running on http://0.0.0.0:5000")
    app.run(host="0.0.0.0", port=5000, debug=True)