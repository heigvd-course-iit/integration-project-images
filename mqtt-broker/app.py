"""Rhino MQTT broker: a small MQTT 3.1.1 broker that publishes simulated
rhino positions itself.

Clients only subscribe. The broker knows one topic per data file in
DATA_DIR: data/<reserve>.csv.gz gives the topic reserves/<reserve>/uplink.

- Clients log in with the shared account MQTT_USERNAME / MQTT_PASSWORD.
- They may subscribe to the known topics only: a wildcard or an unknown
  topic gets a failure code in the SUBACK, then the connection is closed.
- Clients cannot publish: a PUBLISH closes the connection.
- QoS 0 only, no retained messages, no persistent sessions.
- A topic is published while it has at least one subscriber, at RATE
  messages per second. It starts when the first client subscribes and
  stops when the last one leaves; it resumes where it stopped and loops
  over its data file forever.
- Each client has a queue of QUEUE_SIZE messages: when a slow client's
  queue is full, its new messages are dropped (QoS 0), the others are
  not slowed down.

Message (JSON), received_at is the time of publication:
    {"device_id": "rhino-03",
     "received_at": "2026-12-08T13:00:00.123456+00:00",
     "frm_payload": "<base64 of 8 bytes: lat, lon as big-endian int32 x 1e6>"}
"""
import asyncio
import base64
import csv
import gzip
import hmac
import json
import logging
import os
import pathlib
import secrets
import signal
import struct
from datetime import datetime, timezone

PORT = int(os.environ.get("MQTT_PORT", "1883"))
USERNAME = os.environ.get("MQTT_USERNAME", "")
PASSWORD = os.environ.get("MQTT_PASSWORD", "")
RATE = float(os.environ.get("RATE", "1"))         # messages/s per topic
DATA_DIR = pathlib.Path(os.environ.get("DATA_DIR", "data"))
QUEUE_SIZE = int(os.environ.get("QUEUE_SIZE", "1000"))
MAX_CLIENTS = int(os.environ.get("MAX_CLIENTS", "100"))
MAX_PACKET = 64 * 1024        # clients only send small packets

CONNECT, CONNACK, PUBLISH, SUBSCRIBE, SUBACK = 1, 2, 3, 8, 9
UNSUBSCRIBE, UNSUBACK, PINGREQ, PINGRESP, DISCONNECT = 10, 11, 12, 13, 14

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("broker")


class ProtocolError(Exception):
    pass


# --- encoding helpers ----------------------------------------------------

def encode_length(n):
    out = bytearray()
    while True:
        byte, n = n % 128, n // 128
        out.append(byte | (0x80 if n else 0))
        if not n:
            return bytes(out)


def packet(ptype, flags, body):
    return bytes([ptype << 4 | flags]) + encode_length(len(body)) + body


def string(s):
    b = s.encode()
    return struct.pack(">H", len(b)) + b


class Reader:
    """Reads the fields of one packet body."""

    def __init__(self, data):
        self.data, self.pos = data, 0

    def take(self, n):
        if self.pos + n > len(self.data):
            raise ProtocolError("packet too short")
        chunk = self.data[self.pos:self.pos + n]
        self.pos += n
        return chunk

    def u8(self):
        return self.take(1)[0]

    def u16(self):
        return struct.unpack(">H", self.take(2))[0]

    def binary(self):
        return self.take(self.u16())

    def string(self):
        try:
            return self.binary().decode()
        except UnicodeDecodeError:
            raise ProtocolError("invalid UTF-8 string")

    def more(self):
        return self.pos < len(self.data)


async def read_packet(reader, timeout):
    """Return (type, flags, body) of the next packet."""
    first = await asyncio.wait_for(reader.readexactly(1), timeout)
    length, shift = 0, 0
    for _ in range(4):
        byte = (await reader.readexactly(1))[0]
        length |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            break
    else:
        raise ProtocolError("malformed remaining length")
    if length > MAX_PACKET:
        raise ProtocolError("packet too large")
    body = await reader.readexactly(length)
    return first[0] >> 4, first[0] & 0x0F, body


# --- topics ----------------------------------------------------------------

class Topic:
    """One topic, played back from its data file while someone listens."""

    def __init__(self, name, rows):
        self.name = name
        self.prefix = string(name)          # topic name of PUBLISH packets
        self.rows = rows                    # [(device_id, frm_payload)]
        self.pos = 0                        # next row: resumes after a stop
        self.subscribers = set()
        self.task = None
        self.published = 0
        self.dropped = 0

    def subscribe(self, client):
        self.subscribers.add(client)
        if self.task is None:
            log.info("%s: first subscriber, publishing from position %d",
                     self.name, self.pos)
            self.task = asyncio.create_task(self.run())

    def unsubscribe(self, client):
        self.subscribers.discard(client)
        if not self.subscribers and self.task is not None:
            self.task.cancel()
            self.task = None
            log.info("%s: no subscriber left, stopped at position %d",
                     self.name, self.pos)

    def next_packet(self):
        device_id, frm_payload = self.rows[self.pos]
        self.pos = (self.pos + 1) % len(self.rows)
        payload = json.dumps({
            "device_id": device_id,
            "received_at": datetime.now(timezone.utc).isoformat(),
            "frm_payload": frm_payload,
        }).encode()
        return packet(PUBLISH, 0, self.prefix + payload)

    async def run(self):
        loop = asyncio.get_running_loop()
        start, sent = loop.time(), 0
        while True:
            due = int((loop.time() - start) * RATE)
            if due - sent > RATE:           # after a stall: no flood
                sent = due - int(RATE)
            while sent < due:
                pkt = self.next_packet()
                for client in list(self.subscribers):
                    if not client.send(pkt):
                        self.dropped += 1
                self.published += 1
                sent += 1
            await asyncio.sleep(max(0.0, start + (sent + 1) / RATE
                                    - loop.time()))


def load_topics():
    topics = {}
    for path in sorted(DATA_DIR.glob("*.csv.gz")):
        reserve = path.name.removesuffix(".csv.gz")
        rows = []
        with gzip.open(path, "rt", newline="") as fh:
            for r in csv.DictReader(fh):
                raw = struct.pack(">ii", round(float(r["lat"]) * 1e6),
                                  round(float(r["lon"]) * 1e6))
                rows.append((r["animal"], base64.b64encode(raw).decode()))
        name = "reserves/%s/uplink" % reserve
        topics[name] = Topic(name, rows)
        log.info("topic %s: %d positions from %s", name, len(rows), path)
    if not topics:
        raise SystemExit("no data file in %s" % DATA_DIR)
    return topics


# --- clients ---------------------------------------------------------------

class Client:
    def __init__(self, broker, reader, writer):
        self.broker, self.reader, self.writer = broker, reader, writer
        peer = writer.get_extra_info("peername")
        self.peer = "%s:%s" % peer[:2] if peer else "?"
        self.id = None
        self.topics = set()
        self.queue = asyncio.Queue(maxsize=QUEUE_SIZE)
        self.sender = None

    def __str__(self):
        return "%s (%s)" % (self.id, self.peer) if self.id else self.peer

    def send(self, pkt):
        """Queue a PUBLISH; False when the client is too slow."""
        try:
            self.queue.put_nowait(pkt)
            return True
        except asyncio.QueueFull:
            return False

    async def send_loop(self):
        while True:
            self.writer.write(await self.queue.get())
            while not self.queue.empty():
                self.writer.write(self.queue.get_nowait())
            await self.writer.drain()

    def reply(self, pkt):
        self.writer.write(pkt)

    async def run(self):
        try:
            if await self.connect():
                self.sender = asyncio.create_task(self.send_loop())
                await self.session()
        except (asyncio.IncompleteReadError, ConnectionError):
            log.info("%s: connection lost", self)
        except asyncio.TimeoutError:
            log.info("%s: timeout, closing", self)
        except ProtocolError as e:
            log.warning("%s: protocol error: %s", self, e)
        finally:
            self.close()

    async def connect(self):
        ptype, _, body = await read_packet(self.reader, 10)
        if ptype != CONNECT:
            raise ProtocolError("first packet is not CONNECT")
        r = Reader(body)
        proto, level, flags = r.string(), r.u8(), r.u8()
        self.keepalive = r.u16()
        if (proto, level) not in (("MQTT", 4), ("MQIsdp", 3)):
            log.warning("%s: refused: protocol %s level %d (MQTT 3.1.1 "
                        "only)", self, proto, level)
            self.reply(packet(CONNACK, 0, bytes([0, 1])))
            return False
        self.id = r.string()
        if flags & 0x04:                    # will: read and ignore
            r.string()
            r.binary()
        user = r.string() if flags & 0x80 else ""
        password = r.binary() if flags & 0x40 else b""
        if not self.id and not flags & 0x02:
            self.reply(packet(CONNACK, 0, bytes([0, 2])))
            return False
        if not self.id:                     # e.g. mosquitto_sub: the
            self.id = "auto-" + secrets.token_hex(4)    # broker names it
        if not (hmac.compare_digest(user.encode(), USERNAME.encode())
                and hmac.compare_digest(password, PASSWORD.encode())):
            log.warning("%s: refused: wrong user name or password (user "
                        "%r)", self, user)
            self.reply(packet(CONNACK, 0, bytes([0, 4])))
            return False
        self.broker.register(self)
        self.reply(packet(CONNACK, 0, bytes([0, 0])))
        log.info("%s: connected, keepalive %d s", self, self.keepalive)
        return True

    async def session(self):
        timeout = self.keepalive * 1.5 if self.keepalive else None
        while True:
            ptype, flags, body = await read_packet(self.reader, timeout)
            if ptype == SUBSCRIBE:
                self.subscribe(body)
            elif ptype == UNSUBSCRIBE:
                self.unsubscribe(body)
            elif ptype == PINGREQ:
                self.reply(packet(PINGRESP, 0, b""))
            elif ptype == DISCONNECT:
                log.info("%s: disconnected", self)
                return
            elif ptype == PUBLISH:
                raise ProtocolError("clients cannot publish (read-only)")
            else:
                raise ProtocolError("unexpected packet type %d" % ptype)

    def subscribe(self, body):
        r = Reader(body)
        pid = r.u16()
        filters = []
        while r.more():
            filters.append(r.string())
            r.u8()                          # requested QoS: 0 is granted
        if not filters:
            raise ProtocolError("SUBSCRIBE without topic")
        known = [f in self.broker.topics for f in filters]
        self.reply(packet(SUBACK, 0, struct.pack(">H", pid) + bytes(
            0x00 if ok else 0x80 for ok in known)))
        if not all(known):
            bad = [f for f, ok in zip(filters, known) if not ok]
            raise ProtocolError("refused subscription to %s (known topics: "
                                "%s; no wildcards)" % (", ".join(bad), ", "
                                .join(sorted(self.broker.topics))))
        for f in filters:
            if f not in self.topics:
                self.topics.add(f)
                self.broker.topics[f].subscribe(self)
                log.info("%s: subscribed to %s", self, f)

    def unsubscribe(self, body):
        r = Reader(body)
        pid = r.u16()
        while r.more():
            f = r.string()
            if f in self.topics:
                self.topics.discard(f)
                self.broker.topics[f].unsubscribe(self)
                log.info("%s: unsubscribed from %s", self, f)
        self.reply(packet(UNSUBACK, 0, struct.pack(">H", pid)))

    def close(self):
        for f in self.topics:
            self.broker.topics[f].unsubscribe(self)
        self.topics.clear()
        if self.sender:
            self.sender.cancel()
        self.broker.unregister(self)
        self.writer.close()


class Broker:
    def __init__(self):
        self.topics = load_topics()
        self.clients = {}                   # client id -> Client
        self.connections = 0

    def register(self, client):
        old = self.clients.get(client.id)
        if old is not None and old is not client:
            log.info("%s: same client id connected again, closing the "
                     "old connection", old)
            old.close()
        self.clients[client.id] = client

    def unregister(self, client):
        if self.clients.get(client.id) is client:
            del self.clients[client.id]

    async def handle(self, reader, writer):
        if self.connections >= MAX_CLIENTS:
            writer.close()
            return
        self.connections += 1
        try:
            await Client(self, reader, writer).run()
        finally:
            self.connections -= 1

    async def report(self):
        while True:
            await asyncio.sleep(60)
            for t in self.topics.values():
                if t.subscribers or t.published:
                    log.info("%s: %d subscribers, %d published, %d dropped "
                             "in the last minute", t.name,
                             len(t.subscribers), t.published, t.dropped)
                t.published = t.dropped = 0

    async def serve(self):
        server = await asyncio.start_server(self.handle, None, PORT)
        log.info("listening on port %d, %.1f messages/s per topic", PORT,
                 RATE)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        reporter = asyncio.create_task(self.report())
        async with server:
            await stop.wait()
        reporter.cancel()
        log.info("stopped")


def main():
    if not USERNAME or not PASSWORD:
        raise SystemExit("set MQTT_USERNAME and MQTT_PASSWORD")
    if RATE <= 0:
        raise SystemExit("RATE must be positive")
    asyncio.run(Broker().serve())


if __name__ == "__main__":
    main()
