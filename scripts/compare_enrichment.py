"""Compare exported Gold enrichment with the Python reference."""
import json
import math
from pathlib import Path

import pyarrow.dataset as ds

FIELDS = ("grid_id", "weather_hour", "weather_surface_match", "weather_upper_match",
          "temperature_2m", "wind_speed_10m", "temperature_250hPa", "wind_speed_250hPa")


def main():
    with Path("data/processed/history_enriched.jsonl").open() as source:
        sample = {r["event_id"]: r for i, r in enumerate(map(json.loads, source)) if i % 101 == 0}
    gold = ds.dataset("data/gold_exports/ml_features", format="parquet")
    rows = gold.to_table(columns=["event_id", *FIELDS], filter=ds.field("event_id").isin(list(sample)))
    differences = dict.fromkeys(FIELDS, 0)
    for row in rows.to_pylist():
        reference = sample[row["event_id"]]
        for field in FIELDS:
            a, b = row[field], reference[field]
            if a != b and not (isinstance(a, (float, int)) and isinstance(b, (float, int))
                               and math.isclose(a, b, abs_tol=1e-6)):
                differences[field] += 1
    result = dict(sample=len(sample), matched=len(rows), differences=differences)
    Path("reports/enrichment_comparison.json").write_text(json.dumps(result, indent=2))
    print(result)
    if not len(rows) or any(differences.values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
