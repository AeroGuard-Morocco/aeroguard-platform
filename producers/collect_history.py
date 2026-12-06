"""AeroGuard: download and normalize ADS-B Exchange Readsb samples in one run."""
import argparse
import gzip
import hashlib
import json
import math
import re
import sqlite3
import tempfile
import time
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

BASE = 'https://sample-data.adsbexchange.com/readsb-hist'


def number(value):
    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
        return float(value)
    return None


def scale(value, factor):
    value = number(value)
    return None if value is None else value * factor


def parse_snapshot(raw):
    if raw.startswith(b'\x1f\x8b'):
        raw = gzip.decompress(raw)
    payload = json.loads(raw)
    if not isinstance(payload, dict) or number(payload.get('now')) is None or not isinstance(payload.get('aircraft'), list):
        raise ValueError('Format Readsb non reconnu (now ou aircraft absent).')
    return payload


def normalize(a, now, bounds):
    if not isinstance(a, dict):
        return None
    lat, lon = number(a.get('lat')), number(a.get('lon'))
    south, north, west, east = bounds
    if lat is None or lon is None or not (south <= lat < north and west <= lon < east):
        return None
    icao = str(a.get('hex', '')).lower()
    if not re.fullmatch(r'[0-9a-f]{6}', icao):
        return None
    age = number(a.get('seen_pos'))
    if age is None or not 0 <= age <= 60:
        return None
    ts = int(now - age)
    if ts <= 0:
        return None
    alt = a.get('alt_baro')
    return {
        'event_id': hashlib.sha256(f'{icao}|{ts}'.encode()).hexdigest(),
        'event_ts': ts, 'icao24': icao,
        'callsign': str(a.get('flight') or '').strip(),
        'latitude': lat, 'longitude': lon,
        'altitude_m': scale(alt, 0.3048),
        'geo_altitude_m': scale(a.get('alt_geom'), 0.3048),
        'velocity_mps': scale(a.get('gs'), 0.514444),
        'vertical_rate_mps': scale(a.get('baro_rate'), 0.00508),
        'heading_deg': number(a.get('track')),
        'on_ground': True if alt == 'ground' else False if number(alt) is not None else None,
        'source': 'adsbexchange', 'mode': 'replay',
        'snapshot_ts': now, 'position_age_s': age,
    }


def month(value):
    try:
        return datetime.strptime(value, '%Y-%m').date().replace(day=1)
    except ValueError as exc:
        raise argparse.ArgumentTypeError('Format attendu: YYYY-MM') from exc


def months(start, end):
    while start <= end:
        yield start
        start = date(start.year + (start.month == 12), start.month % 12 + 1, 1)


def plan(args):
    now = datetime.now(timezone.utc)
    for day in months(args.start, args.end):
        if day < date(2020, 5, 1) and args.step % 60:
            raise ValueError('Avant mai 2020, utiliser un pas de 60 ou 300 secondes.')
        for hour in sorted(set(args.hours)):
            start = datetime(day.year, day.month, day.day, hour, tzinfo=timezone.utc)
            for i in range(args.count):
                moment = start + timedelta(seconds=i * args.step)
                if moment.date() != day or moment >= now:
                    raise ValueError('Capture future ou hors du premier jour du mois.')
                yield moment


def download(moments, root):
    import requests
    ok = skipped = missing = 0
    with requests.Session() as session:
        for i, moment in enumerate(moments, 1):
            name = moment.strftime('%H%M%SZ.json.gz')
            path = root / moment.strftime('%Y/%m/%d') / name
            if path.exists():
                parse_snapshot(path.read_bytes())
                skipped += 1
                print(f'[{i}/{len(moments)}] Deja disponible: {path}', flush=True)
                continue
            url = f'{BASE}/{moment:%Y/%m/%d}/{name}'
            with session.get(url, timeout=(20, 120)) as response:
                if response.status_code == 404:
                    missing += 1
                    print(f'[{i}/{len(moments)}] Archive absente: {url}', flush=True)
                    time.sleep(2)
                    continue
                if response.status_code in (401, 403, 429):
                    raise RuntimeError(f'HTTP {response.status_code}: arret. Verifier acces et limites du fournisseur.')
                response.raise_for_status()
                raw = response.content
            parse_snapshot(raw)
            if not raw.startswith(b'\x1f\x8b'):
                raw = gzip.compress(raw)
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix('.part')
            tmp.write_bytes(raw)
            tmp.replace(path)
            ok += 1
            print(f'[{i}/{len(moments)}] Telecharge: {path}', flush=True)
            time.sleep(2)
    print(f'Archives nouvelles: {ok}; deja presentes: {skipped}; absentes: {missing}')
    if ok + skipped == 0:
        raise RuntimeError('Aucune archive disponible pour la selection. Verifier les dates.')


def normalize_all(root, output, bounds):
    files = sorted(p for p in root.rglob('*') if p.is_file() and p.name.endswith(('.json.gz', '.json')))
    if not files:
        raise RuntimeError(f'Aucune archive Readsb dans {root}')
    output.parent.mkdir(parents=True, exist_ok=True)
    tmp = output.with_suffix('.part')
    candidates = 0
    with tempfile.TemporaryDirectory(dir=output.parent) as folder:
        with closing(sqlite3.connect(Path(folder) / 'events.sqlite')) as db:
            db.execute('CREATE TABLE events (id TEXT PRIMARY KEY, ts INTEGER, icao TEXT, payload TEXT)')
            for path in files:
                payload = parse_snapshot(path.read_bytes())
                rows = []
                for a in payload['aircraft']:
                    event = normalize(a, float(payload['now']), bounds)
                    if event is not None:
                        rows.append((event['event_id'], event['event_ts'], event['icao24'], json.dumps(event, ensure_ascii=False, allow_nan=False)))
                candidates += len(rows)
                db.executemany('INSERT OR IGNORE INTO events VALUES (?, ?, ?, ?)', rows)
                db.commit()
                print(f'{path}: {len(rows)} positions retenues', flush=True)
            count, aircraft, first, last = db.execute('SELECT count(*), count(DISTINCT icao), min(ts), max(ts) FROM events').fetchone()
            if count == 0:
                raise RuntimeError('Aucune position valide dans la zone. Ancien fichier conserve.')
            with tmp.open('w', encoding='utf-8') as out:
                for (line,) in db.execute('SELECT payload FROM events ORDER BY ts, id'):
                    out.write(line + '\n')
    tmp.replace(output)
    print('\n===== RAPPORT HISTORIQUE =====')
    print('Archives traitees:', len(files))
    print('Positions uniques:', count)
    print('Doublons retires:', candidates - count)
    print('Avions distincts:', aircraft)
    print('Debut UTC:', datetime.fromtimestamp(first, timezone.utc))
    print('Fin UTC:', datetime.fromtimestamp(last, timezone.utc))
    print('Fichier:', output)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--start', type=month, default=date(2024, 6, 1))
    p.add_argument('--end', type=month, default=date(2024, 8, 1))
    p.add_argument('--hours', nargs='+', type=int, choices=range(24), default=[12])
    p.add_argument('--count', type=int, choices=range(1, 61), default=5)
    p.add_argument('--step', type=int, choices=[5, 10, 30, 60, 300], default=60)
    p.add_argument('--input', type=Path, default=Path('data/raw/history'))
    p.add_argument('--output', type=Path, default=Path('data/raw/history_normalized.jsonl'))
    p.add_argument('--bounds', nargs=4, type=float, default=[32, 36, -9, -5], metavar=('SOUTH', 'NORTH', 'WEST', 'EAST'))
    p.add_argument('--authorized-bulk', action='store_true', help='Confirmer accord prealable du fournisseur')
    mode = p.add_mutually_exclusive_group()
    mode.add_argument('--dry-run', action='store_true')
    mode.add_argument('--normalize-only', action='store_true')
    args = p.parse_args()
    s, n, w, e = args.bounds
    if not (-90 <= s < n <= 90 and -180 <= w < e <= 180):
        p.error('Bornes geographiques invalides.')
    try:
        if not args.normalize_only:
            if not date(2016, 7, 1) <= args.start <= args.end <= datetime.now(timezone.utc).date():
                p.error('Periode invalide.')
            moments = list(plan(args))
            print(f'{len(moments)} captures planifiees, avant fichiers deja presents.')
            if args.dry_run:
                print('Premiere:', moments[0], '; derniere:', moments[-1])
                print('Aucun telechargement ni modification.')
                return
            if len(moments) > 60 and not args.authorized_bulk:
                p.error('Obtenir accord du fournisseur avant collecte etendue; utiliser --dry-run en attendant. Seuil local de prudence, non une limite officielle.')
            download(moments, args.input)
        normalize_all(args.input, args.output, args.bounds)
    except (ValueError, OSError, RuntimeError) as exc:
        p.exit(1, f'Erreur: {exc}\n')


if __name__ == '__main__':
    main()
