"""Check the generated positions and draw preview.png.

For every rhino: positions outside the reserve (must be 0), share within
R95 (0.95) and within R50 (about 0.5), step lengths, and the step from
the last fix back to the first (the loop). Draws each reserve with its
home ranges, the positions and the first 360 fixes of every track.

Usage: python check.py (after generate.py)
"""
import csv, gzip, json, math
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from shapely.geometry import shape, Point, Polygon
from shapely import prepared
from pyproj import Transformer
to_m = Transformer.from_crs("EPSG:4326", "EPSG:32736", always_xy=True)
res = json.load(open("reserves.geojson"))
hr = json.load(open("home-ranges.json"))
fig, axes = plt.subplots(1, 3, figsize=(21, 7.5))
for ax, f in zip(axes, res["features"]):
    name = f["properties"]["reserve"]
    poly = shape(f["geometry"])
    rows = list(csv.DictReader(gzip.open(f"../mqtt-broker/data/{name}.csv.gz", "rt")))
    pts = {}
    for r in rows:
        pts.setdefault(r["animal"], []).append((float(r["lon"]), float(r["lat"])))
    x, y = poly.exterior.xy
    ax.plot(x, y, "k-", lw=1.2)
    inside = prepared.prep(poly)
    r95 = hr[name]["r95_m"]
    print(f"== {name}: {len(rows)} rows, r95 {r95} m")
    cols = plt.cm.tab10.colors
    for k, (a, p) in enumerate(sorted(pts.items())):
        p = np.array(p)
        out = sum(not inside.contains(Point(q)) for q in p)
        mx, my = to_m.transform(p[:, 0], p[:, 1])
        m = np.column_stack([mx, my])
        cy, cx = hr[name]["centres"][k]
        ccx, ccy = to_m.transform(cx, cy)
        d = np.hypot(m[:, 0] - ccx, m[:, 1] - ccy)
        steps = np.hypot(*np.diff(m, axis=0).T)
        wrap = math.dist(m[-1], m[0])
        print(f"  {a}: n={len(p)} outside={out} within R95={np.mean(d < r95):.3f} within R50={np.mean(d < r95*0.4807):.3f}"
              f" step mean={steps.mean():.0f} m p95={np.percentile(steps,95):.0f} max={steps.max():.0f} wrap={wrap:.0f} m"
              f" km/day={steps.mean()*48/1000:.1f}")
        ax.scatter(p[::3, 0], p[::3, 1], s=1, alpha=0.15, color=cols[k])
        ax.plot(p[:360, 0], p[:360, 1], "-", lw=0.8, color="k", alpha=0.7)
        # R95 circle
        t = np.linspace(0, 2 * math.pi, 100)
        circ = [Transformer.from_crs("EPSG:32736", "EPSG:4326", always_xy=True).transform(ccx + r95*math.cos(s), ccy + r95*math.sin(s)) for s in t]
        ax.plot(*zip(*circ), "-", color=cols[k], lw=1.5)
        ax.text(cx, cy, a[-2:], fontsize=9, ha="center", weight="bold")
    # overlap of R95 discs
    C = [to_m.transform(c[1], c[0]) for c in hr[name]["centres"]]
    dd = sorted(math.dist(C[i], C[j]) / r95 for i in range(5) for j in range(i+1, 5))
    print("  centre distances / R95:", " ".join(f"{v:.2f}" for v in dd[:6]))
    ax.set_title(f"{name} — R95 {r95} m; black: first 360 fixes (7.5 days)")
    ax.set_aspect(1 / math.cos(math.radians(poly.centroid.y)))
plt.tight_layout(); plt.savefig("preview.png", dpi=80)
