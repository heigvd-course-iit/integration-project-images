"""Generate the simulated rhino positions played back by the MQTT broker.

For each reserve of reserves.geojson (outlines from OpenStreetMap), five
rhinos get a home range: a centre and a radius R95 that holds 95 % of
their positions. Each rhino moves as a random walk pulled back towards
the centre of its home range (an Ornstein-Uhlenbeck process): its
positions spread around the centre in a 2-D normal distribution, dense
near the centre and sparser further out, while consecutive positions
stay close to each other and form a track.

- One fix every FIX_MINUTES (simulated time), STEPS fixes per rhino.
- Every position lies inside the reserve: a step that would leave it is
  drawn again.
- Each track is closed: its last fix is one normal step away from its
  first, so the broker can loop over the data without a jump.
- Home ranges lie inside the reserve (centres at least 1.5 x R95 from
  the fence) and overlap only slightly (centres 1.7 to 2.2 x R95 from
  their nearest neighbour, never closer than 1.7 x R95).

Output: ../mqtt-broker/data/<reserve>.csv.gz, in playback order (fix 0
of rhino-01 to rhino-05, then fix 1, ...), columns
seq, animal, timestamp, lat, lon. The timestamp is the simulated time of
the fix; the broker does not publish it.

Usage: pip install numpy shapely pyproj matplotlib; python generate.py
"""
import csv
import gzip
import io
import json
import math
import pathlib
from datetime import datetime, timedelta, timezone

import numpy as np
from pyproj import Transformer
from shapely import prepared
from shapely.geometry import Point, Polygon, shape

SEED = 20261208
ANIMALS = 5
STEPS = 12_000                 # fixes per rhino: 60,000 per reserve
FIX_MINUTES = 30               # simulated time between two fixes
TAU_HOURS = 36                 # time to "forget" the position (OU)
START = datetime(2026, 1, 1, tzinfo=timezone.utc)

# R95 of the home ranges, in metres, per reserve
R95 = {"babanango": 1800, "ophathe": 1000, "hluhluwe": 2500}

HERE = pathlib.Path(__file__).parent
OUT = HERE.parent / "mqtt-broker" / "data"

# metric projection for the area: UTM zone 36S
to_m = Transformer.from_crs("EPSG:4326", "EPSG:32736", always_xy=True)
to_deg = Transformer.from_crs("EPSG:32736", "EPSG:4326", always_xy=True)


def metric(poly):
    x, y = to_m.transform(*poly.exterior.xy)
    return Polygon(zip(x, y))


def place_centres(rng, reserve, r95):
    """Five centres inside the reserve, slightly overlapping ranges."""
    inner = reserve.buffer(-1.5 * r95)
    inside = prepared.prep(inner)
    minx, miny, maxx, maxy = inner.bounds
    for _ in range(2000):
        centres = []
        for _ in range(20000):
            if len(centres) == ANIMALS:
                return centres
            c = (rng.uniform(minx, maxx), rng.uniform(miny, maxy))
            if not inside.contains(Point(c)):
                continue
            if not centres:
                centres.append(c)
                continue
            d = [math.dist(c, o) for o in centres]
            if min(d) >= 1.7 * r95 and min(d) <= 2.2 * r95:
                centres.append(c)
    raise RuntimeError("no room for the home ranges")


def track(rng, reserve, centre, r95):
    """One closed OU track around centre, every point inside reserve."""
    sigma = r95 / math.sqrt(-2 * math.log(0.05))   # per axis
    a = math.exp(-FIX_MINUTES / 60 / TAU_HOURS)
    step = sigma * math.sqrt(1 - a * a)
    inside = prepared.prep(reserve)
    c = np.array(centre)
    while True:
        pts = np.empty((STEPS + 1, 2))
        p = c + rng.normal(0, sigma, 2)
        while not inside.contains(Point(p)):
            p = c + rng.normal(0, sigma, 2)
        pts[0] = p
        for i in range(1, STEPS + 1):
            while True:
                q = c + (p - c) * a + rng.normal(0, step, 2)
                if inside.contains(Point(q)):
                    break
            pts[i] = p = q
        # close the loop: spread the gap between the end and the start
        # over the whole track, so that fix STEPS equals fix 0
        gap = pts[STEPS] - pts[0]
        pts -= np.outer(np.arange(STEPS + 1) / STEPS, gap)
        pts = pts[:STEPS]
        # a finite walk drifts: move the track so that its mean position
        # is the centre of the home range
        pts += c - pts.mean(axis=0)
        # and scale it around the centre so that exactly 95 % of its
        # positions lie within R95
        d95 = np.percentile(np.hypot(*(pts - c).T), 95)
        pts = c + (pts - c) * (r95 / d95)
        if all(inside.contains(Point(q)) for q in pts):
            return pts


def main():
    rng = np.random.default_rng(SEED)
    OUT.mkdir(parents=True, exist_ok=True)
    reserves = json.loads((HERE / "reserves.geojson").read_text())
    summary = {}
    for f in reserves["features"]:
        name = f["properties"]["reserve"]
        reserve = metric(shape(f["geometry"]))
        r95 = R95[name]
        centres = place_centres(rng, reserve, r95)
        tracks = [track(rng, reserve, c, r95) for c in centres]
        lonlat = [np.column_stack(to_deg.transform(t[:, 0], t[:, 1]))
                  for t in tracks]
        path = OUT / f"{name}.csv.gz"
        # mtime=0: the same data gives the same file, byte for byte
        with gzip.GzipFile(path, "wb", mtime=0) as gz, \
                io.TextIOWrapper(gz, newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["seq", "animal", "timestamp", "lat", "lon"])
            seq = 0
            for i in range(STEPS):
                ts = START + timedelta(minutes=FIX_MINUTES * i)
                for k in range(ANIMALS):
                    lon, lat = lonlat[k][i]
                    w.writerow([seq, "rhino-%02d" % (k + 1),
                                ts.isoformat().replace("+00:00", "Z"),
                                "%.6f" % lat, "%.6f" % lon])
                    seq += 1
        cx, cy = to_deg.transform(*zip(*centres))
        summary[name] = {"r95_m": r95,
                         "centres": [[round(y, 5), round(x, 5)]
                                     for x, y in zip(cx, cy)]}
        print(name, path.name, seq, "positions")
    (HERE / "home-ranges.json").write_text(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
