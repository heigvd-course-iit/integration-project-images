"""Rhino position decoder.

Receives uplink messages from the MQTT client (HTTP POST /decode), decodes
the binary payload into a position and writes it to PostgreSQL, into the
table <DB_SCHEMA>.positions.

Decoding is made deliberately expensive: every message costs DECODE_COST_MS
milliseconds of CPU time, so that a HorizontalPodAutoscaler has a reason to
add replicas when the message rate goes up.

Message format (JSON, as published on the broker):
    {"device_id": "rhino-03",
     "received_at": "2026-12-04T13:00:00.123456+00:00",
     "frm_payload": "<base64 of 8 bytes: lat, lon as big-endian int32 x 1e6>"}
"""
import base64
import hashlib
import json
import logging
import os
import signal
import struct
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import (CONTENT_TYPE_LATEST, Counter, Gauge,
                               generate_latest)
from psycopg import sql
from psycopg_pool import ConnectionPool

VERSION = os.environ.get("APP_VERSION", "dev")
PORT = int(os.environ.get("PORT", "8080"))
RESERVE = os.environ["RESERVE"]
DB_SCHEMA = os.environ.get("DB_SCHEMA", RESERVE)
DECODE_COST_MS = float(os.environ.get("DECODE_COST_MS", "5"))
CONNINFO = "host={} port={} dbname={} user={} password={} connect_timeout=3".format(
    os.environ["DB_HOST"], os.environ.get("DB_PORT", "5432"),
    os.environ["DB_NAME"], os.environ["DB_USER"], os.environ["DB_PASSWORD"])

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("decoder")

DECODED = Counter("decoder_messages_decoded_total",
                  "Messages decoded and written to the database")
ERRORS = Counter("decoder_errors_total",
                 "Messages that could not be decoded or stored")
DELAY = Gauge("decoder_decoding_delay_seconds",
              "Time between reception by the gateway and storage, "
              "for the last message")
INFO = Gauge("decoder_info", "Decoder version", ["version"])
INFO.labels(version=VERSION).set(1)

INSERT = sql.SQL('INSERT INTO {}.positions '
                 '(reserve, animal, lat, lon, "timestamp") '
                 'VALUES (%s, %s, %s, %s, %s)').format(
                     sql.Identifier(DB_SCHEMA))

pool = ConnectionPool(CONNINFO, min_size=1, max_size=4, open=False,
                      timeout=5)
state = {"terminating": False, "db_ok": False, "db_checked": 0.0,
         "count": 0}
lock = threading.Lock()


def burn_cpu(ms):
    """Spend `ms` milliseconds of CPU time (not wall-clock time)."""
    end = time.thread_time() + ms / 1000.0
    x = b"rhino"
    while time.thread_time() < end:
        x = hashlib.sha256(x).digest()


def decode(msg):
    raw = base64.b64decode(msg["frm_payload"])
    lat_i, lon_i = struct.unpack(">ii", raw[:8])
    ts = datetime.fromisoformat(msg["received_at"])
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    burn_cpu(DECODE_COST_MS)
    return msg["device_id"], lat_i / 1e6, lon_i / 1e6, ts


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
    server_version = "rhino-decoder/" + VERSION

    def log_message(self, fmt, *args):  # keep the log readable
        pass

    def reply(self, code, body=b"", ctype="text/plain"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Decoder-Version", VERSION)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/healthz":
            self.reply(200, ("ok, decoder %s\n" % VERSION).encode())
        elif self.path == "/readyz":
            ok = not state["terminating"] and db_ready()
            self.reply(200 if ok else 503,
                       b"ready\n" if ok else b"not ready\n")
        elif self.path == "/metrics":
            self.reply(200, generate_latest(), CONTENT_TYPE_LATEST)
        else:
            self.reply(404, b"not found\n")

    def do_POST(self):
        if self.path != "/decode":
            self.reply(404, b"not found\n")
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            msg = json.loads(self.rfile.read(length))
            animal, lat, lon, ts = decode(msg)
        except Exception as exc:  # noqa: BLE001
            ERRORS.inc()
            log.warning("cannot decode message: %s", exc)
            self.reply(400, b"bad message\n")
            return
        try:
            with pool.connection() as conn:
                conn.execute(INSERT, (RESERVE, animal, lat, lon, ts))
        except Exception as exc:  # noqa: BLE001
            ERRORS.inc()
            log.warning("cannot store message: %s", exc)
            self.reply(503, b"database error\n")
            return
        DECODED.inc()
        DELAY.set((datetime.now(timezone.utc) - ts).total_seconds())
        with lock:
            state["count"] += 1
        self.reply(200, b"ok\n")


def report():
    """Log one line every 10 s: how many messages this Pod decoded."""
    while True:
        time.sleep(10)
        with lock:
            n, state["count"] = state["count"], 0
        log.info("decoder %s: %d messages in the last 10 s (%.1f/s)",
                 VERSION, n, n / 10)


def main():
    server = ThreadingHTTPServer(("", PORT), Handler)
    server.daemon_threads = True

    def on_sigterm(signum, frame):
        # Fail readiness first, so that the Pod leaves the Service
        # endpoints, then stop after the messages in flight are done.
        log.info("SIGTERM received, shutting down in 5 s")
        state["terminating"] = True
        threading.Timer(5, server.shutdown).start()

    signal.signal(signal.SIGTERM, on_sigterm)
    pool.open(wait=False)
    threading.Thread(target=report, daemon=True).start()
    log.info("decoder %s for reserve %s (schema %s), %.1f ms CPU per "
             "message, listening on port %d", VERSION, RESERVE, DB_SCHEMA,
             DECODE_COST_MS, PORT)
    server.serve_forever()
    pool.close()
    log.info("stopped")


if __name__ == "__main__":
    main()
