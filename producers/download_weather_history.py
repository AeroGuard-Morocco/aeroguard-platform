"""Download and normalize historical weather only (no aircraft enrichment)."""
import argparse
import json
import math
import time
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
import requests

ROOT = Path(__file__).resolve().parent
if ROOT.name == 'producers':
    ROOT = ROOT.parent
UTC = timezone.utc
SURFACE = ('temperature_2m', 'relative_humidity_2m', 'precipitation',
           'wind_speed_10m', 'wind_direction_10m', 'pressure_msl', 'cloud_cover')
UPPER = ('visibility', 'temperature_250hPa', 'wind_speed_250hPa',
         'wind_direction_250hPa', 'relative_humidity_250hPa', 'geopotential_height_250hPa')
MODELS = {
    'era5': ('https://archive-api.open-meteo.com/v1/archive', SURFACE),
    'gfs_seamless': ('https://historical-forecast-api.open-meteo.com/v1/forecast', UPPER),
}
GFS_START = date(2021, 3, 23)


def read_jsonl(path):
    with path.open(encoding='utf-8') as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def write_jsonl(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.part')
    try:
        with tmp.open('w', encoding='utf-8') as f:
            for row in rows:
                f.write(json.dumps(row, allow_nan=False) + '\n')
        tmp.replace(path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def month(value):
    return datetime.strptime(value, '%Y-%m').date().replace(day=1)


def month_days(start, end):
    if start > end:
        raise ValueError('start doit preceder end')
    while start <= end:
        yield start
        start = date(start.year + (start.month == 12), start.month % 12 + 1, 1)


def plan(args):
    # Explicit calendar mode works without any aircraft file.
    if args.date or args.start:
        days = [args.date] if args.date else list(month_days(args.start, args.end))
        a, b, c, d = args.bounds
        if not (-90 <= a < b <= 90 and -180 <= c < d <= 180):
            raise ValueError('Bornes geographiques invalides')
        return {(day, f'{lat}:{lon}') for day in days
                for lat in range(a, b) for lon in range(c, d)}
    # Otherwise read only the date and grid of actual historical observations.
    return {(datetime.fromtimestamp(r['event_ts'], UTC).date(),
             f"{math.floor(r['latitude'])}:{math.floor(r['longitude'])}")
            for r in read_jsonl(args.input)}


def available(day, model, today):
    if model == 'era5':
        return day <= today - timedelta(days=6)  # conservative publication delay
    return GFS_START <= day <= today - timedelta(days=2)


def daily(session, cache, model, day, grid, refresh, delay):
    url, fields = MODELS[model]
    lat, lon = map(int, grid.split(':'))
    # versioned cache: independent from older script settings
    path = cache / model / day.isoformat() / f'{lat}_{lon}.json'
    new = refresh or not path.exists()
    if not new:
        record = json.loads(path.read_text(encoding='utf-8'))
    else:
        params = dict(latitude=lat + .5, longitude=lon + .5,
                      start_date=day.isoformat(), end_date=day.isoformat(),
                      timezone='GMT', wind_speed_unit='ms', temperature_unit='celsius',
                      hourly=','.join(fields), models=model, cell_selection='nearest')
        if model == 'era5':
            params['elevation'] = 'nan'
        response = session.get(url, params=params, timeout=(15, 90))
        if not response.ok:
            raise RuntimeError(f'{model} {day} {grid}: HTTP {response.status_code}: {response.text[:500]}')
        record = dict(fetched_ts=int(time.time()), data=response.json())
        time.sleep(delay)
    hourly = record['data']['hourly']
    times = hourly['time']
    if len(times) != 24 or any(v not in hourly or len(hourly[v]) != len(times) for v in fields):
        raise ValueError(f'Reponse incomplete: {model} {day} {grid}')
    if not any(value is not None for v in fields for value in hourly[v]):
        raise ValueError(f'Aucune valeur disponible: {model} {day} {grid}')
    if new:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix('.part')
        tmp.write_text(json.dumps(record, allow_nan=False), encoding='utf-8')
        tmp.replace(path)
    return {t[:13]: {**{v: hourly[v][i] for v in fields},
                     'fetched_ts': record['fetched_ts']}
            for i, t in enumerate(times)}


def weather_rows(session, pairs, cache, today, refresh=False, delay=1):
    for i, (day, grid) in enumerate(sorted(pairs), 1):
        results = {m: daily(session, cache, m, day, grid, refresh, delay)
                   if available(day, m, today) else {} for m in MODELS}
        s, g = results['era5'], results['gfs_seamless']
        if not s and not g:
            print(f'[{i}/{len(pairs)}] {day} {grid}: donnees differees', flush=True)
            continue
        for hour in sorted(set(s) | set(g)):
            surface, upper = s.get(hour, {}), g.get(hour, {})
            yield dict(grid_id=grid, weather_hour=hour, mode='replay',
                       source='open_meteo', weather_model='+'.join(m for m, data in [('era5', surface), ('gfs_seamless', upper)] if data),
                       surface_model='era5' if surface else None,
                       upper_model='gfs_seamless' if upper else None,
                       fetched_ts=max(surface.get('fetched_ts', 0), upper.get('fetched_ts', 0)) or None,
                       **{v: surface.get(v) for v in SURFACE},
                       **{v: upper.get(v) for v in UPPER})
        print(f'[{i}/{len(pairs)}] {day} {grid}: ERA5={bool(s)} GFS={bool(g)}', flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', type=Path, default=ROOT/'data/raw/history_normalized.jsonl')
    p.add_argument('--start', type=month)
    p.add_argument('--end', type=month)
    p.add_argument('--date', type=date.fromisoformat)
    p.add_argument('--bounds', nargs=4, type=int, default=[32,36,-9,-5])
    p.add_argument('--output', type=Path)
    p.add_argument('--cache', type=Path, default=ROOT/'data/weather/cache_v2')
    p.add_argument('--refresh', action='store_true')
    p.add_argument('--dry-run', action='store_true')
    args = p.parse_args()
    if bool(args.start) != bool(args.end) or (args.date and args.start):
        p.error('Utiliser --date OU --start et --end, OU aucun pour lire les vols')
    pairs = plan(args)
    if not pairs:
        p.error('Aucune date/cellule a traiter')
    today = datetime.now(UTC).date()
    if any(day >= today for day, grid in pairs):
        p.error('Le plan contient des dates non historiques')
    requests_max = sum(available(day, m, today) for day, grid in pairs for m in MODELS)
    print(f'Jours: {len({day for day, grid in pairs})}; couples jour/cellule: {len(pairs)}; requetes HTTP max avant cache: {requests_max}', flush=True)
    print('Couples ERA5 non encore publies:', sum(not available(day, 'era5', today) for day, grid in pairs))
    if args.dry_run:
        return
    if not requests_max:
        p.error('Aucune donnee disponible pour cette periode')
    suffix = '_' + args.date.isoformat() if args.date else ''
    output = args.output or ROOT/'data/weather'/f'replay{suffix}.jsonl'
    count = 0
    with requests.Session() as session:
        def counted():
            nonlocal count
            for row in weather_rows(session, pairs, args.cache, today, args.refresh):
                count += 1
                yield row
        write_jsonl(output, counted())
    print(f'Meteo normalisee: {count} lignes -> {output}')


if __name__ == '__main__':
    main()

