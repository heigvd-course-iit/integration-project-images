"""Rhino map.

One page: a map with the recent track and the last position of every
animal of one reserve, read from the table <DB_SCHEMA>.positions.

The application can live under a path prefix (BASE_PATH, e.g. /babanango):
the page is then served at BASE_PATH/ and its data at
BASE_PATH/api/positions. /healthz and /readyz answer with and without the
prefix.
"""
import html
import json
import logging
import os
import time
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from psycopg import sql
from psycopg_pool import ConnectionPool

PORT = int(os.environ.get("PORT", "8080"))
RESERVE = os.environ["RESERVE"]
DB_SCHEMA = os.environ.get("DB_SCHEMA", RESERVE)
BASE_PATH = os.environ.get("BASE_PATH", "").rstrip("/")
MAP_LAT = float(os.environ.get("MAP_LAT", "-28.1957"))
MAP_LON = float(os.environ.get("MAP_LON", "31.5560"))
MAP_ZOOM = float(os.environ.get("MAP_ZOOM", "10"))
TRACK_MINUTES = int(os.environ.get("TRACK_MINUTES", "30"))
CONNINFO = "host={} port={} dbname={} user={} password={} connect_timeout=3".format(
    os.environ["DB_HOST"], os.environ.get("DB_PORT", "5432"),
    os.environ["DB_NAME"], os.environ["DB_USER"], os.environ["DB_PASSWORD"])

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("web-app")

QUERY = sql.SQL('SELECT animal, lat, lon, "timestamp" FROM {}.positions '
                'WHERE "timestamp" > now() - make_interval(mins => %s) '
                'ORDER BY "timestamp" DESC LIMIT 20000').format(
                    sql.Identifier(DB_SCHEMA))
MAX_POINTS = 300          # per animal track
pool = ConnectionPool(CONNINFO, min_size=1, max_size=4, open=False,
                      timeout=5)
state = {"db_ok": False, "db_checked": 0.0}

PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Rhinos - {title}</title>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<style>
  html, body {{ margin: 0; height: 100%; font-family: Arial, sans-serif; }}
  header {{ height: 44px; display: flex; align-items: center; gap: 16px;
           padding: 0 16px; background: #e1251b; color: #fff; }}
  header h1 {{ font-size: 18px; margin: 0; }}
  #status {{ font-size: 14px; opacity: 0.9; }}
  #map {{ position: absolute; top: 44px; bottom: 0; width: 100%; }}
</style>
</head>
<body>
<header><h1>Rhinos - {title}</h1><span id="status">loading...</span></header>
<div id="map"></div>
<script>
const cfg = {cfg};
const map = L.map("map").setView([cfg.lat, cfg.lon], cfg.zoom);
L.tileLayer("https://tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png", {{
  maxZoom: 19,
  attribution: "&copy; OpenStreetMap contributors"
}}).addTo(map);
const layer = L.layerGroup().addTo(map);
const status = document.getElementById("status");

async function refresh() {{
  try {{
    const r = await fetch(cfg.base + "/api/positions");
    if (!r.ok) throw new Error("HTTP " + r.status);
    const data = await r.json();
    layer.clearLayers();
    for (const a of data.animals) {{
      L.polyline(a.track, {{color: "#2b6cb0", weight: 2, opacity: 0.6}})
        .addTo(layer);
      L.circleMarker(a.last, {{radius: 6, color: "#e1251b",
                               fillOpacity: 0.9}})
        .bindTooltip(a.animal + ", " + new Date(a.time).toLocaleString())
        .addTo(layer);
    }}
    status.textContent = data.animals.length + " animals, " + data.count +
      " positions in the last " + cfg.minutes + " min - updated " +
      new Date().toLocaleTimeString();
  }} catch (e) {{
    status.textContent = "no data: " + e.message;
  }}
}}
refresh();
setInterval(refresh, 10000);
</script>
</body>
</html>
"""


def page():
    cfg = {"base": BASE_PATH, "lat": MAP_LAT, "lon": MAP_LON,
           "zoom": MAP_ZOOM, "minutes": TRACK_MINUTES}
    return PAGE.format(title=html.escape(RESERVE.capitalize()),
                       cfg=json.dumps(cfg)).encode()


def positions():
    with pool.connection() as conn:
        rows = conn.execute(QUERY, (TRACK_MINUTES,)).fetchall()
    tracks = OrderedDict()
    for animal, lat, lon, ts in reversed(rows):      # oldest first
        tracks.setdefault(animal, []).append((lat, lon, ts))
    animals = []
    for animal, pts in sorted(tracks.items()):
        step = max(1, len(pts) // MAX_POINTS)
        track = [[p[0], p[1]] for p in pts[::step]]
        last = pts[-1]
        track.append([last[0], last[1]])
        animals.append({"animal": animal, "last": [last[0], last[1]],
                        "time": last[2].isoformat(), "track": track})
    return {"reserve": RESERVE, "count": len(rows), "animals": animals}


def db_ready():
    now = time.monotonic()
    if now - state["db_checked"] > 2:
        try:
            with pool.connection(timeout=2) as conn:
                conn.execute("SELECT 1")
            state["db_ok"] = True
        except Exception as exc:  # noqa: BLE001
            if state["db_ok"]:
                log.warning("database not reachable: %s", exc)
            state["db_ok"] = False
        state["db_checked"] = now
    return state["db_ok"]


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def reply(self, code, body, ctype="text/plain; charset=utf-8",
              headers=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if BASE_PATH and (path == BASE_PATH or
                          path.startswith(BASE_PATH + "/")):
            path = path[len(BASE_PATH):]
        if path == "":
            self.reply(301, b"", headers={"Location": BASE_PATH + "/"})
        elif path == "/":
            self.reply(200, page(), "text/html; charset=utf-8")
        elif path == "/api/positions":
            try:
                body = json.dumps(positions()).encode()
            except Exception as exc:  # noqa: BLE001
                log.warning("query failed: %s", exc)
                self.reply(503, b'{"error": "database"}',
                           "application/json")
                return
            self.reply(200, body, "application/json")
        elif path == "/healthz":
            self.reply(200, b"ok\n")
        elif path == "/readyz":
            ok = db_ready()
            self.reply(200 if ok else 503,
                       b"ready\n" if ok else b"not ready\n")
        else:
            self.reply(404, b"not found\n")


def main():
    pool.open(wait=False)
    server = ThreadingHTTPServer(("", PORT), Handler)
    server.daemon_threads = True
    log.info("map of %s (schema %s) at %s/ on port %d", RESERVE, DB_SCHEMA,
             BASE_PATH, PORT)
    server.serve_forever()


if __name__ == "__main__":
    main()
