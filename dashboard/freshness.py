import os


def selection(mode, now):
    if mode == "live":
        age = int(os.getenv("LIVE_MAX_AGE_S", "600"))
        return {"mode": mode, "source": {"$in": ["opensky", "adsb.lol", "flyitalyadsb"]}, "event_ts": {"$gte": now-age, "$lte": now}}
    if mode not in ("replay", "demo"):
        raise ValueError(mode)
    return {"mode": mode}
