"""Rotate three overlapping searches under one shared request quota."""
import hashlib
import math
import os
import re
import time
from email.utils import parsedate_to_datetime
from pathlib import Path

import requests

from producers.coverage_area import contains

CENTERS = ((32.7, -5), (29.4, -10.3), (23.5, -14.4))
RADIUS_NM = 250
MIN_INTERVAL = 173  # ceil(86400 / 500)


def number(value, factor=1):
    if type(value) in (float, int) and math.isfinite(value):
        return value * factor


def normalize(payload, source="adsb.lol"):
    now = number(payload["now"])
    if now is None:
        raise ValueError("now")
    if now >= 1e12:
        now /= 1000
    for ac in payload["ac"]:
        if not isinstance(ac, dict):
            continue
        code = str(ac.get("hex", "")).lower()
        lat, lon = number(ac.get("lat")), number(ac.get("lon"))
        age = number(ac.get("seen_pos"))
        if (not isinstance(ac.get("hex"), str) or not re.fullmatch("[0-9a-f]{6}", code)
                or lat is None or lon is None or not contains(lat, lon)
                or age is None or not 0 <= age <= 600 or now <= age):
            continue
        ts = int(now - age)
        ground = ac.get("alt_baro") == "ground"
        rate = number(ac.get("baro_rate"), .00508)
        track = number(ac.get("track"))
        yield dict(event_id=hashlib.sha256(f"{code}|{ts}".encode()).hexdigest(),
                   event_ts=ts, icao24=code, callsign=str(ac.get("flight") or "").strip(),
                   latitude=lat, longitude=lon, on_ground=ground,
                   altitude_m=0.0 if ground else number(ac.get("alt_baro"), .3048),
                   geo_altitude_m=number(ac.get("alt_geom"), .3048),
                   velocity_mps=number(ac.get("gs"), 1852 / 3600),
                   vertical_rate_mps=rate if rate is not None else number(ac.get("geom_rate"), .00508),
                   heading_deg=track % 360 if track is not None else None,
                   mode="live", source=source)


def retry_delay(status, header, failures, interval):
    try:
        delay = int(header) if header.isdigit() else parsedate_to_datetime(header).timestamp() - time.time()
    except (TypeError, ValueError, OverflowError):
        delay = 0
    floor = {403: 86400, 429: 3600}.get(status, 0)
    return max(interval, floor, delay, min(3600, interval * 2 ** min(failures, 6)))


FLY_INTERVAL = 10  # 267,840 requests per 31 days


def get_flights(interval=180, once=False, *, flyitaly=False):
    source = "flyitalyadsb" if flyitaly else "adsb.lol"
    if flyitaly:
        key = os.getenv("FLYITALYADSB_API_KEY", "").strip()
        if not key:
            raise RuntimeError("FLYITALYADSB_API_KEY manquante")
    # Shared volume on EC2. Reserve each attempt before network I/O.
    state = Path(os.getenv("ADSB_STATE_DIR", str(Path.home() / ".aeroguard-adsblol")))
    if flyitaly:
        state /= source
    state.mkdir(parents=True, exist_ok=True)
    deadline = state / "next"
    interval = max(interval, FLY_INTERVAL if flyitaly else MIN_INTERVAL)

    def reserve(seconds):
        tmp = state / "next.tmp"
        tmp.write_text(str(time.time() + seconds))
        tmp.replace(deadline)

    failures = 0
    while True:
        with (state / "lock").open("a+b") as lock:
            if os.name == "nt":
                import msvcrt
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
            else:
                import fcntl
                fcntl.flock(lock, fcntl.LOCK_EX)
            if deadline.exists():
                wait = float(deadline.read_text()) - time.time()
                if wait > 0:
                    if once:
                        raise RuntimeError(f"Quota: attendre {math.ceil(wait)} s")
                    time.sleep(wait)
            reserve(interval)
            response = None
            try:
                cursor = state / "sector"
                index = int(cursor.read_text()) % len(CENTERS) if cursor.exists() else 0
                lat, lon = CENTERS[index]
                url = f"https://api.adsb.lol/v2/point/{lat}/{lon}/{RADIUS_NM}"
                headers = {}
                if flyitaly:
                    url = f"https://api.flyitalyadsb.com/v2/lat/{lat}/lon/{lon}/dist/500"
                    headers = {"X-Api-Key": key}
                response = requests.get(url, headers=headers, timeout=(8, 30), allow_redirects=False)
                if response.status_code != 200:
                    raise requests.HTTPError(str(response.status_code))
                rows = list(normalize(response.json(), source))
                reserve(interval)
                tmp = state / "sector.tmp"
                tmp.write_text(str((index + 1) % len(CENTERS)))
                tmp.replace(cursor)
                return rows
            except (requests.RequestException, ValueError, TypeError, KeyError, OverflowError):
                failures += 1
                status = response.status_code if response is not None else 0
                header = response.headers.get("Retry-After", "") if response is not None else ""
                delay = retry_delay(status, header, failures, interval)
                reserve(delay)
                print(f"{source} HTTP {status}, pause {delay:.0f}s", flush=True)
                if once:
                    raise
        time.sleep(delay)
