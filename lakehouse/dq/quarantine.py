"""Séparation et archivage Delta des rejets issus des règles DQ."""

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import IntegralType, StringType


_TABLE_KIND = "aeroguard.tableKind"
_QUARANTINE_KIND = "dq-quarantine-v1"
_JSON_OPTIONS = {
    "ignoreNullFields": "false",
    "timeZone": "UTC",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
    "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
}


def split_observations(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Retourne (valides, invalides). Un statut NULL est traité comme un rejet."""
    passed = F.col("dq_passed").eqNullSafe(True)
    return df.filter(passed), df.filter(~passed)


def write_quarantine(
    df: DataFrame,
    path: str | Path,
    *,
    processing_context: str,
    source_namespace: str,
    record_id_column: str | None = None,
) -> None:
    """Insère une fois les rejets d'un lot dans une table Delta dédiée.

    Le contexte et l'espace de noms sont fournis par l'appelant et restent
    stables au retraitement. L'espace de noms distingue notamment les clusters
    Kafka et les jeux de fichiers. Hors Kafka, fournir un identifiant stable par
    occurrence, par exemple le fichier immuable et l'offset de la ligne. Un
    identifiant créé à chaque exécution ne convient pas.

    La charge JSON et son schéma conservent les valeurs reçues, y compris les
    métadonnées disponibles, même si les colonnes ont des types incompatibles
    avec le contrat. Un payload brut déjà présent dans l'entrée est conservé.
    """
    if processing_context not in {"batch", "replay", "live"}:
        raise ValueError("processing_context doit être batch, replay ou live")
    if not source_namespace.strip():
        raise ValueError("source_namespace doit identifier l'origine technique")

    _, invalid = split_observations(df)
    if invalid.isEmpty():
        return

    types = {field.name: field.dataType for field in df.schema}
    kafka_identity = F.lit(None).cast("string")
    if (
        isinstance(types.get("kafka_topic"), StringType)
        and isinstance(types.get("kafka_partition"), IntegralType)
        and isinstance(types.get("kafka_offset"), IntegralType)
    ):
        topic, partition, offset = (F.col(name) for name in (
            "kafka_topic", "kafka_partition", "kafka_offset"
        ))
        kafka_identity = F.when(
            (F.length(F.trim(topic)) > 0) & (partition >= 0) & (offset >= 0),
            F.to_json(F.struct(topic, partition, offset), _JSON_OPTIONS),
        )

    identity = kafka_identity
    if record_id_column is not None:
        if not isinstance(types.get(record_id_column), (StringType, IntegralType)):
            raise ValueError("record_id_column doit désigner une colonne texte ou entière")
        record_id = F.col(f"`{record_id_column.replace('`', '``')}`").cast("string")
        file_identity = F.when(
            F.length(F.trim(record_id)) > 0,
            F.to_json(F.struct(record_id.alias("record_id")), _JSON_OPTIONS),
        )
        identity = F.coalesce(kafka_identity, file_identity)

    original = [
        F.col(f"`{name.replace('`', '``')}`") for name in df.columns
        if name not in {"dq_errors", "dq_warnings", "dq_passed"}
    ]
    records = invalid.select(
        F.lit(processing_context).alias("processing_context"),
        F.lit(source_namespace).alias("source_namespace"),
        identity.alias("technical_identity"),
        F.to_json(F.struct(*original), _JSON_OPTIONS).alias("original_row_json"),
        F.lit(df.drop("dq_errors", "dq_warnings", "dq_passed").schema.json())
        .alias("original_schema_json"),
        "dq_errors",
        "dq_warnings",
        "dq_passed",
    )
    if not records.filter(F.col("technical_identity").isNull()).isEmpty():
        raise ValueError("Chaque rejet doit avoir des coordonnées Kafka ou un identifiant technique stable")

    key_parts = F.struct("processing_context", "source_namespace", "technical_identity")
    records = records.withColumn(
        "quarantine_id", F.sha2(F.to_json(key_parts, _JSON_OPTIONS), 256)
    ).dropDuplicates(["quarantine_id"])

    spark = df.sparkSession
    target = (
        DeltaTable.createIfNotExists(spark)
        .location(str(path))
        .addColumns(records.schema)
        .property(_TABLE_KIND, _QUARANTINE_KIND)
        .property("delta.isolationLevel", "Serializable")
        .execute()
    )
    properties = target.detail().select("properties").first()["properties"]
    if properties.get(_TABLE_KIND) != _QUARANTINE_KIND:
        raise ValueError("Le chemin doit désigner une table Delta de quarantaine dédiée")

    (
        target.alias("stored")
        .merge(records.alias("incoming"), "stored.quarantine_id = incoming.quarantine_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
