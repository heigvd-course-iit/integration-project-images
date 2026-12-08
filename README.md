# Images of the IIT integration project

Container images for the rhino-tracking project of the course IIT
(IT Infrastructures, HEIG-VD). The students only use these images, they
never build them. The images are public on GHCR:

| Folder | Image | Role |
|---|---|---|
| `mqtt-broker/` | `ghcr.io/heigvd-course-iit/rhino-mqtt-broker:1.0` | MQTT broker that publishes simulated rhino positions |
| `mqtt-client/` | `ghcr.io/heigvd-course-iit/rhino-mqtt-client:1.0` | subscribes to one topic, POSTs each message to the decoder |
| `decoder/` | `ghcr.io/heigvd-course-iit/rhino-decoder:1.0`, `:1.1` | decodes, burns `DECODE_COST_MS` of CPU, writes to PostgreSQL |
| `web-app/` | `ghcr.io/heigvd-course-iit/rhino-web:1.0` | Leaflet map of one reserve |
| `data-generator/` | (none) | generates the positions played back by the broker |

The two decoder versions are built from the same code; only the version
string differs (log lines, `X-Decoder-Version` header, `/healthz`,
`decoder_info` metric). That is all the rolling-update step needs.

## Build and push

The workflow `.github/workflows/images.yml` builds all images and pushes
them to `ghcr.io/heigvd-course-iit` on every push to `main`, or by hand
(Actions → images → Run workflow). After the first push, check in the
organisation's packages that each package is **public**: otherwise the
students' kubelets cannot pull it without an image pull secret.

By hand:

```bash
REGISTRY=ghcr.io/heigvd-course-iit
docker build -t $REGISTRY/rhino-mqtt-broker:1.0 mqtt-broker
docker build -t $REGISTRY/rhino-mqtt-client:1.0 mqtt-client
docker build -t $REGISTRY/rhino-decoder:1.0 decoder
docker build -t $REGISTRY/rhino-decoder:1.1 --build-arg VERSION=1.1 decoder
docker build -t $REGISTRY/rhino-web:1.0 web-app
```

## Message format

Topic `reserves/<reserve>/uplink` (`babanango`, `ophathe`, `hluhluwe`),
payload:

```json
{"device_id": "rhino-03",
 "received_at": "2026-12-08T13:00:00.123456+00:00",
 "frm_payload": "<base64 of 8 bytes: lat, lon, big-endian int32 x 1e6>"}
```

`received_at` is the time the broker published the message: the decoder
stores it as the time of the position, and the web application shows the
last `TRACK_MINUTES` before now.

## MQTT broker

A small MQTT 3.1.1 broker in Python (standard library only, `asyncio`)
that is also the publisher:

- One topic per data file: `data/<reserve>.csv.gz` gives
  `reserves/<reserve>/uplink`.
- One shared account: `MQTT_USERNAME` / `MQTT_PASSWORD`. A wrong login
  gets CONNACK code 4 (bad user name or password).
- Clients can only subscribe, to the exact topic names. A wildcard or an
  unknown topic gets a failure code in the SUBACK, then the broker closes
  the connection (the client logs "broker refused the subscription"). A
  PUBLISH from a client closes the connection too.
- QoS 0 only, no retained messages, no persistent sessions, MQTT 3.1.1
  (and 3.1); an MQTT 5 client is refused with CONNACK code 1.
- A topic is published while it has subscribers: it starts when the first
  client subscribes, stops when the last one leaves, resumes where it
  stopped, and loops over its file forever. All subscribers of a topic
  get the same messages.
- Each client has a queue of `QUEUE_SIZE` messages; a slow client loses
  its own messages, it does not slow down the others.
- The log shows logins, subscriptions, refusals, and every minute the
  messages published and dropped per topic.

| Variable | Default | Meaning |
|---|---|---|
| `MQTT_USERNAME`, `MQTT_PASSWORD` | (required) | the shared account |
| `RATE` | 1 | messages per second, per topic |
| `MQTT_PORT` | 1883 | listening port |
| `QUEUE_SIZE` | 1000 | messages queued per client |
| `MAX_CLIENTS` | 100 | connections |
| `DATA_DIR` | `/app/data` | data files |

The three brokers of the project are three instances of the same image:

| Host name | `RATE` | One cycle of the data |
|---|---|---|
| `mqtt1.iitcourse.ch` | 1 | 16.7 h |
| `mqtt2.iitcourse.ch` | 20 | 50 min |
| `mqtt3.iitcourse.ch` | 100 | 10 min |

With the decoder's default `DECODE_COST_MS=5` and a CPU request of 100m,
mqtt2 makes the HPA add a replica or two, and mqtt3 drives it to its
maximum.

Test with Mosquitto's client:

```bash
mosquitto_sub -h mqtt1.iitcourse.ch -u <user> -P <password> \
  -t reserves/babanango/uplink -v
```

### Deployment on virtual machines

One VM per broker, each with its own static public IP address: all three
listen on port 1883, and the students' network policies allow the brokers
by IP address, so the addresses must not change.

On each VM, with Docker and the Compose plugin installed:

```bash
mkdir rhino-broker && cd rhino-broker
# copy mqtt-broker/compose.yaml and mqtt-broker/.env.example here
cp .env.example .env    # set MQTT_USERNAME, MQTT_PASSWORD, and RATE:
                        # 1 on mqtt1, 20 on mqtt2, 100 on mqtt3
docker compose up -d
docker compose logs -f  # logins, subscriptions, messages per minute
```

The firewall must allow TCP port 1883 from anywhere. Never run two
brokers with the same data on one topic: a student would get each
position twice. To update: `docker compose pull && docker compose up -d`.

## Data generator

`data-generator/generate.py` writes `mqtt-broker/data/<reserve>.csv.gz`
(columns `seq, animal, timestamp, lat, lon`, in playback order).

- Outlines of the reserves from OpenStreetMap (`reserves.geojson`,
  simplified to about 50 m): Babanango Game Reserve (way 1272697939),
  Opathe Game Reserve (way 527008368), Hluhluwe-iMfolozi Park (relation
  2844163). Map data © OpenStreetMap contributors, ODbL.
- Five rhinos per reserve, 12,000 fixes each (one every 30 min of
  simulated time): 60,000 positions per reserve, 10 minutes at 100
  messages/s.
- Each rhino has a home range, a centre and a radius R95 that holds
  exactly 95 % of its positions (1.8 km in Babanango, 1.0 km in Ophathe,
  2.5 km in Hluhluwe). It moves as a random walk pulled back towards the
  centre (Ornstein-Uhlenbeck process): dense near the centre, sparser
  further out, and consecutive positions form a track (3 to 10 km a day).
- All positions lie inside the reserve; home-range centres are at least
  1.5 × R95 from the fence, and 1.7 to 2.2 × R95 from their nearest
  neighbour: the home ranges overlap only slightly.
- Each track is a loop: the last fix is one normal step away from the
  first, so the broker loops without a jump.
- Fixed seed: running the generator again gives the same files, byte for
  byte.

```bash
cd data-generator
pip install -r requirements.txt
python generate.py      # writes ../mqtt-broker/data/*.csv.gz
python check.py         # statistics, and preview.png
```

![Home ranges and the first week of every track](data-generator/preview.png)

| Reserve | Map centre (lat, lon) | Zoom |
|---|---|---|
| `babanango` | -28.26358, 31.08799 | 12 |
| `hluhluwe` | -28.21683, 31.92264 | 11 |
| `ophathe` | -28.41887, 31.43257 | 12 |

The map centres are the centres of the reserves' bounding boxes; the
zoom shows the whole reserve.

## Configuration of the three applications

| Variable | client | decoder | web | Meaning |
|---|---|---|---|---|
| `PORT` | 8080 | 8080 | 8080 | HTTP port |
| `MQTT_HOST`, `MQTT_PORT` | x | | | broker (port default 1883) |
| `MQTT_TOPIC` | x | | | e.g. `reserves/babanango/uplink` |
| `MQTT_USERNAME`, `MQTT_PASSWORD` | x | | | broker login |
| `DECODER_URL` | x | | | e.g. `http://decoder:8080/decode` |
| `RESERVE` | | x | x | reserve name |
| `DB_HOST`, `DB_PORT`, `DB_NAME` | | x | x | PostgreSQL (port default 5432) |
| `DB_USER`, `DB_PASSWORD` | | x | x | database login |
| `DB_SCHEMA` | | x | x | default: `RESERVE` |
| `DECODE_COST_MS` | | x | | CPU ms per message, default 5 |
| `BASE_PATH` | | | x | path prefix, e.g. `/babanango` |
| `MAP_LAT`, `MAP_LON`, `MAP_ZOOM` | | | x | initial view, default -28.1957, 31.5560, 10 |
| `TRACK_MINUTES` | | | x | length of the tracks, default 30 |

Endpoints: `/healthz` (alive), `/readyz` (client: connected to the broker
and subscribed; decoder and web: database reachable), `/metrics` (client
and decoder).
