"""Statistiques DQ calculées sur les colonnes émises par les validateurs."""

import json
from pathlib import Path

from pyspark.sql import DataFrame, functions as F


def _reason_counts(df: DataFrame, column: str) -> dict[str, int]:
    # Un motif compte au plus une fois par observation.
    counts = (
        df.select(F.explode(F.array_distinct(column)).alias("reason"))
        .filter(F.col("reason").isNotNull())
        .groupBy("reason")
        .count()
        .collect()
    )
    return {row.reason: row["count"] for row in counts}


def build_dq_report(df: DataFrame) -> dict:
    """Calcule un rapport de lot. Les taux sont des fractions entre 0 et 1."""
    passed = F.col("dq_passed").eqNullSafe(True)
    counts = df.agg(
        F.count("*").alias("total"),
        F.count(F.when(passed, 1)).alias("valid"),
        F.count(F.when(~passed, 1)).alias("invalid"),
        F.count(F.when(
            F.size(F.array_compact("dq_warnings")) > 0, 1
        )).alias("with_warnings"),
    ).first().asDict()
    total = counts["total"]
    if total != counts["valid"] + counts["invalid"]:
        raise ValueError("Invariant DQ violé : total différent de valides + invalides")

    return {
        **counts,
        "validity_rate": counts["valid"] / total if total else 0.0,
        "rejection_rate": counts["invalid"] / total if total else 0.0,
        "errors_by_reason": _reason_counts(df, "dq_errors") if total else {},
        "warnings_by_reason": _reason_counts(df, "dq_warnings") if total else {},
    }


def export_dq_report(report: dict, path: str | Path) -> Path:
    """Écrit un document JSON UTF-8 dans un fichier local configurable."""
    destination = Path(path)
    content = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(content + "\n", encoding="utf-8")
    return destination
