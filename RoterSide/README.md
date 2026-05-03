# GPS Router + Flask Server

This project collects GPS data from a router and serves the latest location through a Flask API.

## Recent Modifications (March 2026)

The backend was updated with a new aggregated endpoint that combines multiple GPS reads in one call.

- Added a new route: GET /api/snapshot
- This route runs 3 internal reads in parallel:
  - latest GPS data
  - GPS history
  - vehicle status
- Response format:

```json
{
  "latest": { ... },
  "history": [ ... ],
  "status": { ... }
}
```

- The history sub-query is cached server-side for 60 seconds to reduce repeated processing.
- Error handling was added: if one sub-query fails, the endpoint returns HTTP 500 and includes the failed part name.
- Existing endpoints were kept unchanged and still work as before.

## Project Structure

```text
files/
├─ gps_v59.py
└─ FlaskServer/
  └─ server.py
```

## Overview

1. The router OPS script reads GPS values from the router CLI.
2. It sends latitude, longitude, speed, and altitude to the Flask server.
3. The Flask server stores the latest sample in memory.
4. Clients fetch the latest GPS sample from the API.

## Components

### Router Script: gps_v59.py

- Runs periodically on the router using OPS.
- Executes:

```text
display gps 0
```

- Extracts:
  - latitude
  - longitude
  - speed
  - altitude
- Pushes values to:

```text
http://<SERVER_HOST>/api/gps/<secret>/<lat>/<lon>/<spd>/<alt>/<bus_id>
```

### Flask API: FlaskServer/server.py

- Maintains the most recent GPS record in memory.
- Adds headers for ngrok warning bypass and CORS.

## API Routes

Base URL:

```text
http://<HOST>:5000
```

| Method | Route | Description |
|---|---|---|
| GET | /api/gps/<secret>/<lat>/<lon>/<spd>/<alt>/<bus_id> | Router submits one GPS sample via URL path |
| GET | /api/gps | Client reads latest GPS sample |
| POST | /api/gps | Fallback JSON update route |
| GET | /health | Backend health status |

### 1) GET /api/gps/<secret>/<lat>/<lon>/<spd>/<alt>/<bus_id>

Purpose: Router pushes GPS values.

Example request path:

```text
/api/gps/<secret>/36.8065/10.1815/45.2/120.0/BUS-42
```

Example response:

```json
{
  "message": "GPS data stored",
  "id": "<mongodb_id>"
}
```

### 2) GET /api/gps

Purpose: Return the latest stored GPS sample.

Example response:

```json
{
  "latitude": "36.8065000000",
  "longitude": "10.1815000000",
  "speed": "45.2000000000",
  "altitude": "120.0000000000",
  "timestamp": "2026-03-24T12:00:00Z"
}
```

### 3) POST /api/gps

Purpose: Fallback route for clients that send JSON body.

Example request body:

```json
{
  "latitude": 36.8065,
  "longitude": 10.1815,
  "speed": 45.2,
  "altitude": 120.0
}
```

Example response:

```json
{
  "status": "ok"
}
```

## Quick Start

Install dependencies:

```bash
pip install flask pymongo
```

Run server:

```bash
cd FlaskServer
python server.py
```

Expected startup logs (normal behavior):

```text
Flask GPS Server running on http://0.0.0.0:5000
* Running on http://127.0.0.1:5000
```

Note: seeing `127.0.0.1` in the console is normal for local testing.

Server endpoint:

```text
http://0.0.0.0:5000
```

## Configuration Notes

- Update SERVER_HOST in gps_v59.py to your public host or ngrok domain.
- Current router host value is set in gps_v59.py.
- Optional environment variables:
  - ROUTER_SECRET (default: router-transtu-secret)
  - MONGO_URI (default: mongodb://localhost:27017/)
- Start ngrok from PowerShell with:

```powershell
ngrok http --scheme http --domain=janae-categorical-adaptively.ngrok-free.dev 5000
```

- Important: If ngrok is started without `--scheme http`, it redirects HTTP to HTTPS.
- The router cannot follow that redirect, so the request fails silently.
- The Flask server includes:
  - ngrok-skip-browser-warning: true
  - Access-Control-Allow-Origin: *

## Troubleshooting Summary

Excellent! The full pipeline is finally working:

Router GPS -> 4G/LTE -> ngrok -> Flask -> API

Root causes identified:

- ngrok was started without `--scheme http`, causing silent HTTP -> HTTPS redirect failure.
- 4G PDP session dropped intermittently due to Tunisie Telecom signal instability.

Remember for next time:

- Always start ngrok with `--scheme http --domain=...`.
- If data stops coming, run `display cellular 0/0/0 all` and confirm `Packet Session Status = Active`.
- If PDP is `Inactive`, cycle the Cellular interface to force reconnect.
