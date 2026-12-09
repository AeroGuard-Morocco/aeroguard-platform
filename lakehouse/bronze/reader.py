"""Lecture progressive de fichiers JSONL locaux, au grain de la ligne physique."""

import hashlib
import json
import os
import re
from collections.abc import Iterator
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path
from typing import BinaryIO

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType


BRONZE_SCHEMA = StructType([
    StructField("raw_payload", StringType(), nullable=False),
    StructField("source_file", StringType(), nullable=False),
    StructField("file_fingerprint", StringType(), nullable=False),
    StructField("line_no", LongType(), nullable=False),
    StructField("technical_id", StringType(), nullable=False),
    StructField("ingest_ts", TimestampType(), nullable=False),
    StructField("source", StringType(), nullable=False),
    StructField("mode", StringType(), nullable=False),
])

_HASH_BLOCK_SIZE = 1024 * 1024
_LFS_VERSION = b"version https://git-lfs.github.com/spec/v1"


class GitLFSPointerError(ValueError):
    """Le fichier attendu est représenté par un pointeur Git LFS."""


def _fingerprint(stream: BinaryIO, path: Path) -> str:
    digest = hashlib.sha256()
    block = stream.read(_HASH_BLOCK_SIZE)
    if len(block) <= 1024 and block.startswith(_LFS_VERSION):
        header = block.splitlines()
        if (
            header[0] == _LFS_VERSION
            and any(re.fullmatch(rb"oid sha256:[a-f0-9]{64}", line) for line in header[1:])
            and any(re.fullmatch(rb"size [0-9]+", line) for line in header[1:])
        ):
            raise GitLFSPointerError(
                f"{path} est un pointeur Git LFS. Récupérer le contenu réel avant la lecture Bronze."
            )
    while block:
        digest.update(block)
        block = stream.read(_HASH_BLOCK_SIZE)
    return digest.hexdigest()


def _file_state(stream: BinaryIO) -> tuple[int, int, int]:
    stat = os.fstat(stream.fileno())
    return stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def iter_jsonl_records(
    path: str | Path,
    *,
    source: str,
    mode: str,
    source_namespace: str,
) -> Iterator[dict[str, str | int | datetime]]:
    """Émet une ligne Bronze par ligne physique d'un fichier local immuable."""
    if not all(value.strip() for value in (source, mode, source_namespace)):
        raise ValueError("source, mode et source_namespace doivent être renseignés")

    path = Path(path)
    with path.open("rb") as stream:
        initial_state = _file_state(stream)
        fingerprint = _fingerprint(stream, path)
        if _file_state(stream) != initial_state:
            raise OSError(f"Le fichier {path} a changé pendant le calcul de son empreinte")
        stream.seek(0)
        ingest_ts = datetime.now(timezone.utc)
        for line_no, raw_line in enumerate(stream, start=1):
            if raw_line.endswith(b"\n"):
                raw_line = raw_line[:-1].removesuffix(b"\r")
            try:
                payload = raw_line.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise ValueError(f"UTF-8 invalide dans {path} à la ligne {line_no}") from exc

            identity = json.dumps(
                ["bronze-jsonl-v1", source_namespace, fingerprint, line_no],
                ensure_ascii=False,
                separators=(",", ":"),
            )
            yield {
                "raw_payload": payload,
                "source_file": str(path),
                "file_fingerprint": fingerprint,
                "line_no": line_no,
                "technical_id": hashlib.sha256(identity.encode("utf-8")).hexdigest(),
                "ingest_ts": ingest_ts,
                "source": source,
                "mode": mode,
            }
        if _file_state(stream) != initial_state:
            raise OSError(f"Le fichier {path} a changé pendant la lecture de ses lignes")


def iter_bronze_frames(
    spark: SparkSession,
    path: str | Path,
    *,
    source: str,
    mode: str,
    source_namespace: str,
    batch_size: int = 1_000,
) -> Iterator[DataFrame]:
    """Construit des DataFrames de taille bornée avec le schéma Bronze explicite."""
    if batch_size < 1:
        raise ValueError("batch_size doit être strictement positif")

    records = iter_jsonl_records(
        path, source=source, mode=mode, source_namespace=source_namespace
    )
    try:
        while batch := list(islice(records, batch_size)):
            yield spark.createDataFrame(batch, schema=BRONZE_SCHEMA)
    finally:
        records.close()
