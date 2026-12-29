import os
import time
import hashlib
import requests
from dotenv import load_dotenv

load_dotenv()

API = "https://opensky-network.org/api/states/all"
TOKEN_URL = (
    "https://auth.opensky-network.org/auth/realms/"
    "opensky-network/protocol/openid-connect/token"
)

token = None
expires_at = 0


def get_token():
    global token, expires_at

    if token and time.time() < expires_at:
        return token

    response = requests.post(
        TOKEN_URL,
        data={
            "grant_type": "client_credentials",
            "client_id": os.environ["OPENSKY_CLIENT_ID"],
            "client_secret": os.environ[
                "OPENSKY_CLIENT_SECRET"
            ]
        },
        timeout=30
    )

    response.raise_for_status()
    result = response.json()

    token = result["access_token"]

    expires_at = (
        time.time() + result["expires_in"] - 30
    )

    return token


def get_flights():
    global token
    for attempt in range(3):
        try:
            return _fetch()
        except requests.HTTPError as error:
            status = error.response.status_code
            if status == 401 and attempt == 0:
                token = None
                continue
            if status == 429:
                delay = error.response.headers.get("Retry-After", "")
                time.sleep(max(120, int(delay) if delay.isdigit() else 900))
                raise
            if status < 500 or attempt == 2:
                raise
        except (requests.Timeout, requests.ConnectionError):
            if attempt == 2:
                raise
        time.sleep(2 ** attempt)


def _fetch():

    response = requests.get(
        API,
        headers={
            "Authorization": f"Bearer {get_token()}"
        },
        #les ligne oriz et ver de maroc pour player les aeroports maroccains
        params={
            "lamin": 32,
            "lamax": 36,
            "lomin": -9,
            "lomax": -5
        },
        timeout=30
    )

    response.raise_for_status()
    flights = []

    for s in response.json().get("states") or []:

        if len(s) < 17 or not s[0] or s[3] is None or s[5] is None or s[6] is None:
            continue

        event_id = hashlib.sha256(
            f"{s[0]}|{s[3]}".encode()
        ).hexdigest()

        flights.append({
            "event_id": event_id,
            "event_ts": s[3],
            "icao24": s[0],
            "callsign": (s[1] or "").strip(),
            "latitude": s[6],
            "longitude": s[5],
            "altitude_m": s[7],
            "geo_altitude_m": s[13],
            "velocity_mps": s[9],
            "vertical_rate_mps": s[11],
            "heading_deg": s[10],
            "on_ground": s[8],
            "mode": "live"
        })

    return flights


if __name__ == "__main__":

    import json
    from pathlib import Path

    data = get_flights()

    path = Path("data/raw/sample.jsonl")
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w") as f:
        for row in data:
            f.write(json.dumps(row) + "\n")

    print("Positions récupérées :", len(data))