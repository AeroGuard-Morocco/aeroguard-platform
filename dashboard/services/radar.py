"""Radar conventions. MongoDB stores SI units and UTC epoch seconds."""
import math

FT = 1 / 0.3048
KT = 3600 / 1852
ALTITUDE = (-1000, 30000)
SPEED = (0, 600)


def finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def measure(value, unit="", factor=1, digits=0):
    if not finite(value):
        return "Indisponible"
    return f"{value * factor:,.{digits}f} {unit}".replace(",", " ").strip()


def coords(row):
    lat, lon = row.get("latitude"), row.get("longitude")
    if finite(lat) and finite(lon) and abs(lat) <= 90 and abs(lon) <= 180:
        return [lat, lon]  # Leaflet LatLng


def direction(row):
    angle = row.get("heading_deg")
    if finite(angle) and 0 <= angle <= 360:
        return angle % 360


def identity(row):
    key = f"{row.get('source') or ''}:{row['icao24']}"
    return key + (":" + str(row["segment_id"]) if row.get("segment_id") else "")


def aircraft(records, altitude=ALTITUDE, speed=SPEED, flagged=False, weather=False):
    result = {}
    seen = set()
    for r in sorted(records, key=lambda x: x["event_ts"], reverse=True):
        pair = (r.get("source"), r.get("icao24"))
        if not r.get("icao24") or not coords(r) or pair in seen:
            continue
        seen.add(pair)
        if flagged and not r.get("alert_flag") or weather and not r.get("weather_surface_match"):
            continue
        if all(bounds == full or finite(x) and bounds[0] <= x <= bounds[1]
               for x, bounds, full in [(r.get("altitude_m"), altitude, ALTITUDE),
                                       (r.get("velocity_mps"), speed, SPEED)]):
            result[identity(r)] = r
    return result


def segments(records, gap):
    parts = []
    for row in sorted(records, key=lambda r: r["event_ts"]):
        if not parts or row["event_ts"] - parts[-1][-1]["event_ts"] > gap:
            parts.append([])
        parts[-1].append(row)
    return parts


def lines(parts):
    paths = []
    for part in parts:
        line = []
        for row in part:
            point = coords(row)
            if not point:
                line = []
            else:
                line.append(point)
                if len(line) == 2:
                    paths.append(line)
    return paths
