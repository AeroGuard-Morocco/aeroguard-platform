"""Radar perimeter (Natural Earth 1:10m, MAR and ESH dissolved), lat/lon."""
import json
import math
from pathlib import Path

OUTLINE = json.loads(Path(__file__).with_name("coverage.json").read_text())
BOUNDS = dict(lamin=20.7, lamax=36, lomin=-17.2, lomax=-1)


def contains(lat, lon):
    if not all(type(v) in (int, float) and math.isfinite(v) for v in (lat, lon)):
        return False
    inside = False
    y, x = OUTLINE[-1]
    for ny, nx in OUTLINE:
        if min(y, ny) <= lat <= max(y, ny):
            cross = (lon - x) * (ny - y) - (lat - y) * (nx - x)
            if abs(cross) < 1e-12 and min(x, nx) <= lon <= max(x, nx):
                return True
            if (ny > lat) != (y > lat) and (cross < 0) == (ny > y):
                inside = not inside
        y, x = ny, nx
    return inside
