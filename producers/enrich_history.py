"""Offline historical aircraft/weather left join. No network or dependencies."""
import argparse
import json
import math
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if ROOT.name == 'producers':
    ROOT = ROOT.parent
UTC = timezone.utc
FIELDS = ('temperature_2m', 'relative_humidity_2m', 'precipitation',
          'wind_speed_10m', 'wind_direction_10m', 'pressure_msl', 'cloud_cover',
          'visibility', 'temperature_250hPa', 'wind_speed_250hPa',
          'wind_direction_250hPa', 'relative_humidity_250hPa', 'geopotential_height_250hPa')


def read_jsonl(path):
    with path.open(encoding='utf-8') as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def key(r):
    return (f"{math.floor(r['latitude'])}:{math.floor(r['longitude'])}",
            datetime.fromtimestamp(r['event_ts'], UTC).strftime('%Y-%m-%dT%H'))


def numeric(v):
    return isinstance(v, (float, int)) and not isinstance(v, bool) and math.isfinite(v)


def enrich(r, w, tolerance=1000):
    grid, hour = key(r)
    alt, h = r.get('geo_altitude_m'), w.get('geopotential_height_250hPa')
    gap = abs(alt-h) if numeric(alt) and numeric(h) else None
    upper_match = (r.get('on_ground') is False and gap is not None and gap <= tolerance
                   and numeric(w.get('wind_speed_250hPa')) and numeric(w.get('temperature_250hPa')))
    return {**r, 'grid_id': grid, 'weather_hour': hour,
            **{v: w.get(v) for v in FIELDS},
            'weather_model': w.get('weather_model'),
            'weather_fetched_ts': w.get('fetched_ts'),
            'weather_surface_match': numeric(w.get('temperature_2m')),
            'weather_upper_match': upper_match,
            'weather_altitude_gap_m': gap,
            'wind_at_altitude': w.get('wind_speed_250hPa') if upper_match else None,
            'temperature_at_altitude': w.get('temperature_250hPa') if upper_match else None,
            'wind_direction_at_altitude': w.get('wind_direction_250hPa') if upper_match else None,
            'humidity_at_altitude': w.get('relative_humidity_250hPa') if upper_match else None}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', type=Path, default=ROOT/'data/raw/history_normalized.jsonl')
    p.add_argument('--weather', type=Path)
    p.add_argument('--output', type=Path)
    p.add_argument('--date', type=date.fromisoformat)
    p.add_argument('--altitude-tolerance', type=float, default=1000)
    args = p.parse_args()
    if not math.isfinite(args.altitude_tolerance) or args.altitude_tolerance < 0:
        p.error('Tolerance altitude invalide')
    suffix = '_' + args.date.isoformat() if args.date else ''
    weather = args.weather or ROOT/'data/weather'/f'replay{suffix}.jsonl'
    output = args.output or ROOT/'data/processed'/f'history_enriched{suffix}.jsonl'
    if output.resolve() in {args.input.resolve(), weather.resolve()}:
        p.error('La sortie doit etre differente des fichiers source')
    lookup = {}
    for w in read_jsonl(weather):
        if w.get('mode') != 'replay':
            raise ValueError('Meteo historique mode=replay attendue')
        k = w['grid_id'], w['weather_hour']
        if k in lookup:
            raise ValueError(f'Cle meteo dupliquee: {k}')
        lookup[k] = w
    if not lookup:
        raise ValueError('Fichier meteo vide')
    output.parent.mkdir(parents=True, exist_ok=True)
    temp = output.with_suffix(output.suffix + '.part')
    n = s = u = matched = 0
    try:
        with temp.open('w', encoding='utf-8') as f:
            for r in read_jsonl(args.input):
                k = key(r)
                if args.date and k[1][:10] != args.date.isoformat():
                    continue
                e = enrich(r, lookup.get(k, {}), args.altitude_tolerance)
                f.write(json.dumps(e, allow_nan=False) + '\n')
                n += 1
                matched += k in lookup
                s += e['weather_surface_match']
                u += e['weather_upper_match']
        if not n:
            raise ValueError('Aucune observation aerienne selectionnee')
        temp.replace(output)
    except BaseException:
        temp.unlink(missing_ok=True)
        raise
    print(f'Positions: {n}; cellule/heure trouvee: {matched} ({matched/n:.1%})')
    print(f'Meteo surface: {s} ({s/n:.1%}); altitude compatible: {u} ({u/n:.1%})')
    print('Fichier enrichi:', output)


if __name__ == '__main__':
    main()
