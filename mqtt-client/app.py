"""Rhino MQTT client.

Subscribes to one topic of an MQTT broker and forwards every message, as
it is, to the decoder (HTTP POST to DECODER_URL). Each message is sent on
a new TCP connection, so that the decoder Service spreads the messages
over all decoder Pods.

Port PORT serves /healthz (process alive), /readyz (connected to the
broker and subscribed) and /metrics (Prometheus format).
"""
import logging
import os
import queue
import secrets
import socket
import threading
import time
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import paho.mqtt.client as mqtt
from prometheus_client import (CONTENT_TYPE_LATEST, Counter, Gauge,
                               generate_latest)

PORT = int(os.environ.get("PORT", "8080"))
MQTT_HOST = os.environ["MQTT_HOST"]
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_TOPIC = os.environ["MQTT_TOPIC"]
MQTT_USERNAME = os.environ.get("MQTT_USERNAME")
MQTT_PASSWORD = os.environ.get("MQTT_PASSWORD")
DECODER_URL = os.environ["DECODER_URL"]
WORKERS = int(os.environ.get("FORWARD_WORKERS", "8"))

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("mqtt-client")

RECEIVED = Counter("client_messages_received_total",
                   "Messages received from the broker")
FORWARDED = Counter("client_messages_forwarded_total",
                    "Messages accepted by the decoder")
FAILED = Counter("client_forward_errors_total",
                 "Messages the decoder did not accept after 3 attempts")
DROPPED = Counter("client_messages_dropped_total",
                  "Messages dropped because the queue was full")
CONNECTED = Gauge("client_connected", "1 when connected to the broker")

url = urlsplit(DECODER_URL)
backlog = queue.Queue(maxsize=5000)
state = {"connected": False, "received": 0, "forwarded": 0, "failed": 0}
lock = threading.Lock()


def forward(payload):
    """POST one message to the decoder on a fresh connection."""
    conn = HTTPConnection(url.hostname, url.port or 80, timeout=5)
    try:
        conn.request("POST", url.path or "/", body=payload,
                     headers={"Content-Type": "application/json",
                              "Connection": "close"})
        status = conn.getresponse().status
        return 200 <= status < 300
    finally:
        conn.close()


def worker():
    while True:
        payload = backlog.get()
        for attempt in range(3):
            try:
                if forward(payload):
                    FORWARDED.inc()
                    with lock:
                        state["forwarded"] += 1
                    break
            except OSError:
                pass
            time.sleep(0.2 * (attempt + 1))
        else:
            FAILED.inc()
            with lock:
                state["failed"] += 1


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        log.warning("broker refused the connection: %s", reason_code)
        return
    log.info("connected to %s:%d, subscribing to %s",
             MQTT_HOST, MQTT_PORT, MQTT_TOPIC)
    client.subscribe(MQTT_TOPIC, qos=0)


def on_subscribe(client, userdata, mid, reason_codes, properties):
    if any(rc.is_failure for rc in reason_codes):
        log.warning("broker refused the subscription to %s (wrong topic?)",
                    MQTT_TOPIC)
        return
    log.info("subscribed to %s", MQTT_TOPIC)
    state["connected"] = True
    CONNECTED.set(1)


def on_disconnect(client, userdata, flags, reason_code, properties):
    log.warning("disconnected from the broker: %s", reason_code)
    state["connected"] = False
    CONNECTED.set(0)


def on_connect_fail(client, userdata):
    log.warning("cannot connect to %s:%d (name, network or policy?)",
                MQTT_HOST, MQTT_PORT)


def on_message(client, userdata, msg):
    RECEIVED.inc()
    with lock:
        state["received"] += 1
    try:
        backlog.put_nowait(msg.payload)
    except queue.Full:
        DROPPED.inc()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def reply(self, code, body, ctype="text/plain"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/healthz":
            self.reply(200, b"ok\n")
        elif self.path == "/readyz":
            ok = state["connected"]
            self.reply(200 if ok else 503,
                       b"connected\n" if ok else b"not connected\n")
        elif self.path == "/metrics":
            self.reply(200, generate_latest(), CONTENT_TYPE_LATEST)
        else:
            self.reply(404, b"not found\n")


def report():
    while True:
        time.sleep(10)
        with lock:
            r, f, e = state["received"], state["forwarded"], state["failed"]
            state["received"] = state["forwarded"] = state["failed"] = 0
        log.info("last 10 s: %d received, %d forwarded, %d failed, "
                 "%d queued", r, f, e, backlog.qsize())


def main():
    for _ in range(WORKERS):
        threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=report, daemon=True).start()
    client_id = "rhino-%s-%s" % (socket.gethostname(), secrets.token_hex(3))
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=client_id)
    if MQTT_USERNAME:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.on_subscribe = on_subscribe
    client.on_connect_fail = on_connect_fail
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    log.info("client %s: broker %s:%d, topic %s, decoder %s",
             client_id, MQTT_HOST, MQTT_PORT, MQTT_TOPIC, DECODER_URL)
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=30)
    client.loop_start()
    server = ThreadingHTTPServer(("", PORT), Handler)
    server.daemon_threads = True
    server.serve_forever()


if __name__ == "__main__":
    main()
